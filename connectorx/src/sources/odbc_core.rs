//! Shared ODBC source machinery for generic ODBC, Db2, and Sybase.
//!
//! Backends provide connection-string handling, SQL dialects, error conversion, and
//! buffer/type policy. This module owns the common ODBC execution, metadata,
//! columnar batch parsing, primitive conversion, count, and partition helpers.

use std::{
    borrow::Cow,
    convert::TryFrom,
    fmt::Debug,
    marker::PhantomData,
    num::{NonZeroUsize, ParseFloatError},
    sync::{Arc, Condvar, Mutex, MutexGuard},
};

pub(crate) use crate::sql_odbc::OdbcSqlDialect;
use anyhow::anyhow;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use odbc_api::handles::StatementConnection;
use odbc_api::sys::{Date, Time, Timestamp};
use odbc_api::{
    buffers::{AnySlice, BufferDesc, ColumnarAnyBuffer, Indicator, TextRowSet},
    environment, Bit, BlockCursor, Connection, ConnectionOptions, Cursor, CursorImpl, CursorRow,
    DataType, Environment, Nullability, Nullable, ResultSetMetadata,
};
use rust_decimal::{Decimal, Error as DecimalParseError};

use crate::{
    errors::ConnectorXError,
    sources::{
        odbc_common::{
            param_bool_param, param_u32_param, param_usize_param, LOGIN_TIMEOUT_SECS_PARAM,
            MAX_CONNECTIONS_PARAM, QUERY_TIMEOUT_SECS_PARAM, REPLACE_INVALID_UTF16_PARAM,
            REPLACE_INVALID_UTF8_PARAM,
        },
        PartitionParser, SourcePartition,
    },
    sql::CXQuery,
    typesystem::TypeSystem,
};

pub(crate) type OdbcCursor = CursorImpl<StatementConnection<Connection<'static>>>;
pub(crate) type OdbcBlockCursor = BlockCursor<OdbcCursor, ColumnarAnyBuffer>;

pub(crate) const MAX_BATCH_SIZE: usize = 65_536;
pub(crate) const MAX_STR_LEN: usize = 64 * 1024 * 1024;
pub(crate) const MAX_VARIABLE_COLUMN_BUFFER_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_BATCH_BUFFER_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OdbcLobStrategy {
    #[default]
    Bounded,
    Piecewise,
}

impl OdbcLobStrategy {
    pub(crate) fn parse(value: &str) -> Result<Self, anyhow::Error> {
        match value.to_ascii_lowercase().as_str() {
            "bounded" | "buffered" | "off" | "false" | "0" => Ok(Self::Bounded),
            "piecewise" | "sqlgetdata" | "on" | "true" | "1" => Ok(Self::Piecewise),
            _ => Err(anyhow!(
                "lob_strategy must be either 'bounded' or 'piecewise'"
            )),
        }
    }
}

#[derive(Debug)]
pub(crate) struct OdbcConnectionLimiter {
    max_connections: usize,
    active_connections: Mutex<usize>,
    available: Condvar,
}

#[derive(Debug)]
pub(crate) struct OdbcConnectionPermit {
    limiter: Arc<OdbcConnectionLimiter>,
}

impl OdbcConnectionLimiter {
    pub(crate) fn new(max_connections: usize) -> Arc<Self> {
        assert!(max_connections > 0);
        Arc::new(Self {
            max_connections,
            active_connections: Mutex::new(0),
            available: Condvar::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub(crate) fn acquire(self: &Arc<Self>) -> OdbcConnectionPermit {
        let mut active = self.lock_active_connections();
        while *active >= self.max_connections {
            active = self
                .available
                .wait(active)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        *active += 1;
        OdbcConnectionPermit {
            limiter: Arc::clone(self),
        }
    }

    fn lock_active_connections(&self) -> MutexGuard<'_, usize> {
        self.active_connections
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Drop for OdbcConnectionPermit {
    fn drop(&mut self) {
        let mut active = self.limiter.lock_active_connections();
        *active = active.saturating_sub(1);
        self.limiter.available.notify_one();
    }
}

pub(crate) fn connection_limiter(
    max_connections: Option<usize>,
    default_max_connections: usize,
) -> Result<Arc<OdbcConnectionLimiter>, anyhow::Error> {
    let max_connections = max_connections.unwrap_or(default_max_connections.max(1));
    if max_connections == 0 {
        return Err(anyhow!("max_connections must be at least 1"));
    }
    // Bound concurrent driver buffers even for an unbounded partition list.
    Ok(OdbcConnectionLimiter::new(max_connections.min(8)))
}

pub(crate) fn validate_batch_and_buffer_limits(
    source_name: &'static str,
    batch_size_name: &'static str,
    batch_size: usize,
    max_str_len_name: &'static str,
    max_str_len: usize,
) -> Result<(), anyhow::Error> {
    if batch_size == 0 {
        return Err(anyhow!(
            "{source_name} {batch_size_name} must be at least 1"
        ));
    }
    if batch_size > MAX_BATCH_SIZE {
        return Err(anyhow!(
            "{source_name} {batch_size_name}={} exceeds maximum {}; lower {batch_size_name} to avoid oversized ODBC batch buffers",
            batch_size,
            MAX_BATCH_SIZE
        ));
    }
    if max_str_len == 0 {
        return Err(anyhow!(
            "{source_name} {max_str_len_name} must be at least 1"
        ));
    }
    if max_str_len > MAX_STR_LEN {
        return Err(anyhow!(
            "{source_name} {max_str_len_name}={} exceeds maximum {} bytes; use a smaller buffer or cast/substr large columns",
            max_str_len,
            MAX_STR_LEN
        ));
    }
    let variable_column_buffer_bytes = batch_size.checked_mul(max_str_len).ok_or_else(|| {
        anyhow!(
            "{source_name} {batch_size_name} * {max_str_len_name} overflows usize; lower one of the values"
        )
    })?;
    if variable_column_buffer_bytes > MAX_VARIABLE_COLUMN_BUFFER_BYTES {
        return Err(anyhow!(
            "{source_name} {batch_size_name} * {max_str_len_name} reserves {} bytes per variable-width column, exceeding maximum {}; lower one of the values",
            variable_column_buffer_bytes,
            MAX_VARIABLE_COLUMN_BUFFER_BYTES
        ));
    }
    Ok(())
}

/// Bytes one row occupies in a bound ODBC column buffer, including its length
/// indicator.
fn buffer_desc_row_bytes(desc: BufferDesc) -> usize {
    let indicator = std::mem::size_of::<isize>();
    let value = match desc {
        BufferDesc::Text { max_str_len } => max_str_len.saturating_add(1),
        BufferDesc::WText { max_str_len } => max_str_len.saturating_add(1).saturating_mul(2),
        BufferDesc::Binary { max_bytes } => max_bytes,
        _ => 16,
    };
    value.saturating_add(indicator)
}

/// Returns the batch size to bind for `schema`, shrinking `batch_size` when the
/// driver-reported column widths would make the batch buffers exceed
/// `MAX_VARIABLE_COLUMN_BUFFER_BYTES` for one column or `MAX_BATCH_BUFFER_BYTES`
/// in total. Driver widths are not capped by `max_str_len`, so a long/LOB column
/// could otherwise reserve gigabytes per batch.
pub(crate) fn bounded_batch_size<TS>(
    source_name: &'static str,
    schema: &[TS],
    column_buffer_max_lens: &[usize],
    names: &[String],
    batch_size: usize,
) -> Result<usize, anyhow::Error>
where
    TS: OdbcTypePolicy,
{
    if schema.len() != column_buffer_max_lens.len()
        || schema.len() != names.len()
        || batch_size == 0
    {
        return Err(anyhow!("inconsistent ODBC buffer metadata or empty batch"));
    }
    let mut widest = 0_usize;
    let mut widest_index = 0_usize;
    let mut row_bytes = 0_usize;
    for (index, (ty, &max_len)) in schema.iter().zip(column_buffer_max_lens).enumerate() {
        let bytes = buffer_desc_row_bytes(ty.buffer_desc(max_len));
        row_bytes = row_bytes
            .checked_add(bytes)
            .ok_or_else(|| anyhow!("ODBC row width overflow"))?;
        if bytes > widest {
            widest = bytes;
            widest_index = index;
        }
    }
    if row_bytes == 0 {
        return Ok(batch_size);
    }
    let column_name = names
        .get(widest_index)
        .map(String::as_str)
        .unwrap_or("<unnamed>");
    if row_bytes > MAX_BATCH_BUFFER_BYTES || widest > MAX_VARIABLE_COLUMN_BUFFER_BYTES {
        return Err(anyhow!(
            "{source_name} column {column_name:?} (index {widest_index}) needs {widest} bytes per value, row needs {row_bytes} bytes exceeding the {MAX_BATCH_BUFFER_BYTES}-byte batch limit; use lob_strategy=piecewise or CAST/SUBSTR the column"
        ));
    }
    let bounded = batch_size
        .min(MAX_VARIABLE_COLUMN_BUFFER_BYTES / widest)
        .min(MAX_BATCH_BUFFER_BYTES / row_bytes);
    if bounded < batch_size {
        log::warn!(
            "{source_name} reducing ODBC batch size from {batch_size} to {bounded} rows: column {column_name:?} needs {widest} bytes per value and a row needs {row_bytes} bytes of bound buffers"
        );
    }
    Ok(bounded)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OdbcExecutionOptions {
    pub(crate) login_timeout_secs: Option<u32>,
    pub(crate) query_timeout_secs: Option<usize>,
}

impl OdbcExecutionOptions {
    pub(crate) fn new(
        login_timeout_secs: Option<u32>,
        query_timeout_secs: Option<usize>,
    ) -> Result<Self, anyhow::Error> {
        if matches!(login_timeout_secs, Some(0)) {
            return Err(anyhow!("login_timeout_secs must be at least 1"));
        }
        if matches!(query_timeout_secs, Some(0)) {
            return Err(anyhow!("query_timeout_secs must be at least 1"));
        }
        Ok(Self {
            login_timeout_secs,
            query_timeout_secs,
        })
    }

    pub(crate) fn connection_options(self) -> ConnectionOptions {
        ConnectionOptions {
            login_timeout_sec: self.login_timeout_secs,
            ..ConnectionOptions::default()
        }
    }
}

pub(crate) trait OdbcRuntimeOptions {
    fn max_connections(&self) -> Option<usize>;
    fn login_timeout_secs(&self) -> Option<u32>;
    fn query_timeout_secs(&self) -> Option<usize>;
    fn replace_invalid_utf16(&self) -> bool;
    fn replace_invalid_utf8(&self) -> bool;
}

pub(crate) struct ResolvedOdbcRuntimeOptions {
    pub(crate) connection_limiter: Arc<OdbcConnectionLimiter>,
    pub(crate) execution_options: OdbcExecutionOptions,
    pub(crate) replace_invalid_utf16: bool,
    pub(crate) replace_invalid_utf8: bool,
}

pub(crate) fn resolve_runtime_options<O>(
    params: Option<&[(String, String)]>,
    options: &O,
    default_max_connections: usize,
) -> Result<ResolvedOdbcRuntimeOptions, anyhow::Error>
where
    O: OdbcRuntimeOptions,
{
    let replace_invalid_utf16 = params
        .map(|params| param_bool_param(params, REPLACE_INVALID_UTF16_PARAM))
        .transpose()?
        .flatten()
        .unwrap_or(options.replace_invalid_utf16());
    let replace_invalid_utf8 = params
        .map(|params| param_bool_param(params, REPLACE_INVALID_UTF8_PARAM))
        .transpose()?
        .flatten()
        .unwrap_or(options.replace_invalid_utf8());
    let max_connections = params
        .map(|params| param_usize_param(params, MAX_CONNECTIONS_PARAM))
        .transpose()?
        .flatten()
        .or(options.max_connections());
    Ok(ResolvedOdbcRuntimeOptions {
        connection_limiter: connection_limiter(max_connections, default_max_connections)?,
        execution_options: execution_options_from_params(params, options)?,
        replace_invalid_utf16,
        replace_invalid_utf8,
    })
}

pub(crate) fn execution_options_from_params<O>(
    params: Option<&[(String, String)]>,
    options: &O,
) -> Result<OdbcExecutionOptions, anyhow::Error>
where
    O: OdbcRuntimeOptions,
{
    OdbcExecutionOptions::new(
        params
            .map(|params| param_u32_param(params, LOGIN_TIMEOUT_SECS_PARAM))
            .transpose()?
            .flatten()
            .or(options.login_timeout_secs()),
        params
            .map(|params| param_usize_param(params, QUERY_TIMEOUT_SECS_PARAM))
            .transpose()?
            .flatten()
            .or(options.query_timeout_secs()),
    )
}

pub trait OdbcCoreError:
    From<ConnectorXError>
    + From<odbc_api::Error>
    + From<anyhow::Error>
    + From<ParseFloatError>
    + From<DecimalParseError>
    + From<chrono::ParseError>
    + Send
    + Debug
{
    fn get_nrows_failed() -> Self;
    fn no_result_set(query: String) -> Self;
    fn parse_value(value: String, ty: &'static str) -> Self;
    fn connection_timeout(source_name: &'static str, timeout_secs: u32, cause: String) -> Self;
    fn query_timeout(
        source_name: &'static str,
        query: String,
        timeout_secs: usize,
        cause: String,
    ) -> Self;
    fn invalid_partition_bound(
        source_name: &'static str,
        column_name: &str,
        bound_name: &'static str,
        value: String,
        reason: &'static str,
    ) -> Self;
    fn invalid_utf16(
        source_name: &'static str,
        column_name: Option<&str>,
        row_index: usize,
        byte_offset: usize,
        surrogate: u16,
    ) -> Self;
    fn invalid_utf8(
        source_name: &'static str,
        column_name: Option<&str>,
        row_index: usize,
        byte_offset: usize,
    ) -> Self;
}

/// Backend-specific ODBC metadata and buffer policy for the shared parser.
pub trait OdbcTypePolicy: TypeSystem + Copy + Debug {
    fn source_name() -> &'static str;
    fn max_str_len_env() -> &'static str;
    fn nullable(self) -> bool;
    fn buffer_desc(self, max_str_len: usize) -> BufferDesc;

    /// Return the per-column variable buffer length. `default_max_len` is a
    /// fallback for drivers that do not report useful metadata, not a cap on
    /// precise driver-reported widths.
    fn buffer_max_len(self, data_type: DataType, default_max_len: usize) -> usize {
        if data_type
            .column_size()
            .is_some_and(|n| n.get() > usize::MAX / 4)
        {
            return usize::MAX;
        }
        match self.buffer_desc(default_max_len) {
            BufferDesc::Text { .. } => data_type
                .utf8_len()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(default_max_len),
            BufferDesc::WText { .. } => data_type
                .column_size()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(default_max_len),
            BufferDesc::Binary { .. } => data_type
                .column_size()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(default_max_len),
            _ => default_max_len,
        }
    }
}

impl OdbcSqlDialect {
    fn fetch_count<E>(
        self,
        source_name: &'static str,
        conn: &str,
        query: &str,
        connection_limiter: &Arc<OdbcConnectionLimiter>,
        execution_options: OdbcExecutionOptions,
    ) -> Result<usize, E>
    where
        E: OdbcCoreError,
    {
        let count = self.count_query(&CXQuery::naked(query))?;
        fetch_count_query(
            source_name,
            conn,
            count.as_str(),
            connection_limiter,
            execution_options,
        )
    }

    fn count_query(self, query: &CXQuery) -> Result<CXQuery, ConnectorXError> {
        crate::sql_odbc::count_query(query, &self)
    }
}

pub(crate) struct OdbcSourceState<TS, E> {
    pub(crate) conn: String,
    pub(crate) origin_query: Option<String>,
    pub(crate) queries: Vec<CXQuery<String>>,
    pub(crate) names: Vec<String>,
    pub(crate) schema: Vec<TS>,
    pub(crate) batch_size: usize,
    pub(crate) max_str_len: usize,
    pub(crate) connection_limiter: Arc<OdbcConnectionLimiter>,
    pub(crate) execution_options: OdbcExecutionOptions,
    pub(crate) unknown_type_fallback_to_varchar: bool,
    pub(crate) replace_invalid_utf16: bool,
    pub(crate) replace_invalid_utf8: bool,
    _marker: PhantomData<E>,
}

impl<TS, E> OdbcSourceState<TS, E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    pub(crate) fn new(
        conn: String,
        batch_size: usize,
        max_str_len: usize,
        unknown_type_fallback_to_varchar: bool,
        runtime_options: ResolvedOdbcRuntimeOptions,
    ) -> Self {
        Self {
            conn,
            origin_query: None,
            queries: vec![],
            names: vec![],
            schema: vec![],
            batch_size,
            max_str_len,
            connection_limiter: runtime_options.connection_limiter,
            execution_options: runtime_options.execution_options,
            unknown_type_fallback_to_varchar,
            replace_invalid_utf16: runtime_options.replace_invalid_utf16,
            replace_invalid_utf8: runtime_options.replace_invalid_utf8,
            _marker: PhantomData,
        }
    }

    pub(crate) fn set_queries<Q: ToString>(&mut self, queries: &[CXQuery<Q>]) {
        self.queries = queries.iter().map(|q| q.map(Q::to_string)).collect();
    }

    pub(crate) fn set_origin_query(&mut self, query: Option<String>) {
        self.origin_query = query;
    }

    pub(crate) fn fetch_metadata<F>(&mut self, map_type: F) -> Result<(), E>
    where
        F: Fn(DataType, Nullability, &str) -> Result<TS, E>,
    {
        if self.queries.is_empty() {
            return Err(
                anyhow!("{} metadata requires at least one query", TS::source_name()).into(),
            );
        }

        let first_query = self.queries[0].to_string();
        let metadata = fetch_metadata_with_data_types::<TS, E, _>(
            TS::source_name(),
            &self.conn,
            &first_query,
            self.max_str_len,
            &self.connection_limiter,
            self.execution_options,
            None,
            map_type,
        )?;
        self.names = metadata.names;
        self.schema = metadata.schema;
        Ok(())
    }

    pub(crate) fn result_rows(&mut self, sql_dialect: OdbcSqlDialect) -> Result<Option<usize>, E> {
        match &self.origin_query {
            Some(query) => Ok(Some(sql_dialect.fetch_count::<E>(
                TS::source_name(),
                &self.conn,
                query,
                &self.connection_limiter,
                self.execution_options,
            )?)),
            None => Ok(None),
        }
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.names.clone()
    }

    pub(crate) fn schema(&self) -> Vec<TS> {
        self.schema.clone()
    }

    pub(crate) fn partition(self, sql_dialect: OdbcSqlDialect) -> Vec<OdbcSourcePartition<TS, E>> {
        self.queries
            .iter()
            .map(|query| {
                OdbcSourcePartition::new(
                    self.conn.clone(),
                    query,
                    &self.names,
                    &self.schema,
                    self.max_str_len,
                    self.batch_size,
                    Arc::clone(&self.connection_limiter),
                    self.execution_options,
                    self.replace_invalid_utf16,
                    self.replace_invalid_utf8,
                    sql_dialect,
                )
            })
            .collect()
    }
}

pub(crate) struct OdbcSourcePartition<TS, E> {
    conn: String,
    query: CXQuery<String>,
    names: Arc<[String]>,
    schema: Arc<[TS]>,
    max_str_len: usize,
    nrows: usize,
    ncols: usize,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    sql_dialect: OdbcSqlDialect,
    _marker: PhantomData<E>,
}

impl<TS, E> OdbcSourcePartition<TS, E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    fn new(
        conn: String,
        query: &CXQuery<String>,
        names: &[String],
        schema: &[TS],
        max_str_len: usize,
        batch_size: usize,
        connection_limiter: Arc<OdbcConnectionLimiter>,
        execution_options: OdbcExecutionOptions,
        replace_invalid_utf16: bool,
        replace_invalid_utf8: bool,
        sql_dialect: OdbcSqlDialect,
    ) -> Self {
        Self {
            conn,
            query: query.clone(),
            names: names.to_vec().into(),
            schema: schema.to_vec().into(),
            max_str_len,
            nrows: 0,
            ncols: schema.len(),
            batch_size,
            connection_limiter,
            execution_options,
            replace_invalid_utf16,
            replace_invalid_utf8,
            sql_dialect,
            _marker: PhantomData,
        }
    }
}

impl<TS, E> SourcePartition for OdbcSourcePartition<TS, E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    type TypeSystem = TS;
    type Parser<'a>
        = OdbcParser<TS, E>
    where
        Self: 'a;
    type Error = E;

    fn result_rows(&mut self) -> Result<(), Self::Error> {
        let cquery = self.sql_dialect.count_query(&self.query)?;
        self.nrows = fetch_count_query::<E>(
            TS::source_name(),
            &self.conn,
            cquery.as_str(),
            &self.connection_limiter,
            self.execution_options,
        )?;
        Ok(())
    }

    fn parser(&mut self) -> Result<Self::Parser<'_>, Self::Error> {
        let connection_permit = self.connection_limiter.acquire();
        let mut cursor = execute_query::<E>(
            TS::source_name(),
            &self.conn,
            self.query.as_str(),
            self.execution_options,
        )?;
        if cursor.num_result_cols()? as usize != self.schema.len() {
            return Err(anyhow!("ODBC partition column count changed").into());
        }
        let mut widths = Vec::with_capacity(self.schema.len());
        for (i, ty) in self.schema.iter().enumerate() {
            widths.push(ty.buffer_max_len(cursor.col_data_type((i + 1) as u16)?, self.max_str_len));
        }
        let batch_size = bounded_batch_size(
            TS::source_name(),
            &self.schema,
            &widths,
            &self.names,
            self.batch_size,
        )?;
        let buffer = ColumnarAnyBuffer::try_from_descs(
            batch_size,
            self.schema
                .iter()
                .zip(&widths)
                .map(|(ty, max_len)| ty.buffer_desc(*max_len)),
        )?;
        let cursor = cursor.bind_buffer(buffer)?;
        Ok(OdbcParser::new(
            cursor,
            Arc::clone(&self.names),
            Arc::clone(&self.schema),
            self.replace_invalid_utf16,
            self.replace_invalid_utf8,
            connection_permit,
        ))
    }

    fn nrows(&self) -> usize {
        self.nrows
    }

    fn ncols(&self) -> usize {
        self.ncols
    }
}

pub struct OdbcParser<TS, E> {
    cursor: OdbcBlockCursor,
    batch: OdbcBatch,
    names: Arc<[String]>,
    schema: Arc<[TS]>,
    ncols: usize,
    current_cell: usize,
    is_finished: bool,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    _connection_permit: OdbcConnectionPermit,
    _marker: PhantomData<(TS, E)>,
}

impl<TS, E> OdbcParser<TS, E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    pub(crate) fn new(
        cursor: OdbcBlockCursor,
        names: Arc<[String]>,
        schema: Arc<[TS]>,
        replace_invalid_utf16: bool,
        replace_invalid_utf8: bool,
        connection_permit: OdbcConnectionPermit,
    ) -> Self {
        let ncols = schema.len();
        debug_assert_eq!(names.len(), ncols);
        Self {
            cursor,
            batch: OdbcBatch::with_capacity(ncols),
            names,
            schema,
            ncols,
            current_cell: 0,
            is_finished: false,
            replace_invalid_utf16,
            replace_invalid_utf8,
            _connection_permit: connection_permit,
            _marker: PhantomData,
        }
    }

    fn next_position(&mut self) -> Option<(usize, usize)> {
        if self.ncols == 0 {
            return None;
        }
        let cell_index = self.current_cell;
        self.current_cell += 1;
        Some((cell_index / self.ncols, cell_index % self.ncols))
    }

    pub(crate) fn next_cell(&mut self) -> Option<OdbcValue<'_>> {
        let (row_index, col_index) = self.next_position()?;
        self.batch.cell(row_index, col_index)
    }

    pub(crate) fn next_string(&mut self) -> Result<Option<String>, E> {
        let source_name = TS::source_name();
        let Some((row_index, col_index)) = self.next_position() else {
            return Ok(None);
        };
        let column_name = self.names.get(col_index).map(String::as_str);
        match self.batch.cell(row_index, col_index) {
            Some(OdbcValue::Bytes(bytes)) => Ok(Some(
                decode_utf8_to_string::<E>(
                    bytes.as_ref(),
                    source_name,
                    col_index,
                    column_name,
                    row_index,
                    self.replace_invalid_utf8,
                )?
                .into_owned(),
            )),
            Some(cell) => Ok(Some(cell.to_utf8_string())),
            None => Ok(None),
        }
    }

    pub(crate) fn next_bytes<T>(&mut self) -> Result<Option<&[u8]>, E> {
        let source_name = TS::source_name();
        let Some((row_index, col_index)) = self.next_position() else {
            return Ok(None);
        };
        match self.batch.bytes(row_index, col_index) {
            Some(bytes) => Ok(bytes),
            None => Err(ConnectorXError::cannot_produce::<T>(Some(format!(
                "{source_name} typed value for byte-only parser"
            )))
            .into()),
        }
    }

    pub(crate) fn required_cell<T>(&mut self, ty: &'static str) -> Result<OdbcValue<'_>, E> {
        let source_name = TS::source_name();
        let value = self.next_cell();
        Ok(value.ok_or_else(|| {
            ConnectorXError::cannot_produce::<T>(Some(format!(
                "{source_name} NULL for non-null {ty}"
            )))
        })?)
    }

    pub(crate) fn required_bytes<T>(&mut self, ty: &'static str) -> Result<&[u8], E> {
        let source_name = TS::source_name();
        let value = self.next_bytes::<T>()?;
        Ok(value.ok_or_else(|| {
            ConnectorXError::cannot_produce::<T>(Some(format!(
                "{source_name} NULL for non-null {ty}"
            )))
        })?)
    }

    pub(crate) fn required_string<T>(&mut self, ty: &'static str) -> Result<String, E> {
        let source_name = TS::source_name();
        let value = self.next_string()?;
        Ok(value.ok_or_else(|| {
            ConnectorXError::cannot_produce::<T>(Some(format!(
                "{source_name} NULL for non-null {ty}"
            )))
        })?)
    }
}

impl<'a, TS, E> PartitionParser<'a> for OdbcParser<TS, E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    type TypeSystem = TS;
    type Error = E;

    fn fetch_next(&mut self) -> Result<(usize, bool), Self::Error> {
        if self.ncols == 0 {
            self.is_finished = true;
            return Ok((0, true));
        }
        assert!(matches!(self.current_cell.checked_rem(self.ncols), Some(0)));
        let remaining_cells = self.batch.nrows * self.ncols - self.current_cell;
        if remaining_cells > 0 {
            return Ok((remaining_cells / self.ncols, self.is_finished));
        } else if self.is_finished {
            return Ok((0, self.is_finished));
        }

        self.batch.nrows = 0;
        if let Some(batch) = self.cursor.fetch_with_truncation_check(true)? {
            let num_rows = batch.num_rows();
            let num_cols = batch.num_cols();
            self.batch.nrows = num_rows;
            for col_index in 0..num_cols {
                self.batch.replace_column::<E>(
                    col_index,
                    batch.column(col_index),
                    self.names.get(col_index).map(String::as_str),
                    self.schema.get(col_index).copied(),
                    TS::source_name(),
                    TS::max_str_len_env(),
                    self.replace_invalid_utf16,
                )?;
            }
            self.batch.truncate_columns(num_cols);
        } else {
            self.batch.clear();
            self.is_finished = true;
        }

        self.current_cell = 0;
        Ok((self.batch.nrows, self.is_finished))
    }
}

#[derive(Default)]
struct OdbcBatch {
    columns: Vec<OdbcColumn>,
    nrows: usize,
}

impl OdbcBatch {
    fn with_capacity(ncols: usize) -> Self {
        Self {
            columns: Vec::with_capacity(ncols),
            nrows: 0,
        }
    }

    fn clear(&mut self) {
        self.columns.clear();
        self.nrows = 0;
    }

    fn replace_column<E>(
        &mut self,
        col_index: usize,
        column: AnySlice<'_>,
        column_name: Option<&str>,
        column_type: Option<impl Debug + Copy>,
        source_name: &'static str,
        max_str_len_env: &'static str,
        replace_invalid_utf16: bool,
    ) -> Result<(), E>
    where
        E: OdbcCoreError,
    {
        ensure_column_not_truncated::<E>(
            &column,
            source_name,
            max_str_len_env,
            col_index,
            column_name,
            column_type,
        )?;
        if col_index == self.columns.len() {
            let mut value = OdbcColumn::Unsupported;
            value.replace_from_slice::<E>(
                column,
                self.nrows,
                source_name,
                col_index,
                column_name,
                replace_invalid_utf16,
            )?;
            self.columns.push(value);
        } else {
            self.columns[col_index].replace_from_slice::<E>(
                column,
                self.nrows,
                source_name,
                col_index,
                column_name,
                replace_invalid_utf16,
            )?;
        }
        Ok(())
    }

    fn truncate_columns(&mut self, ncols: usize) {
        self.columns.truncate(ncols);
    }

    fn cell(&self, row_index: usize, col_index: usize) -> Option<OdbcValue<'_>> {
        self.columns[col_index].cell(row_index)
    }

    fn bytes(&self, row_index: usize, col_index: usize) -> Option<Option<&[u8]>> {
        self.columns[col_index].bytes(row_index)
    }
}

pub(crate) fn ensure_column_not_truncated<E>(
    column: &AnySlice<'_>,
    source_name: &'static str,
    max_str_len_env: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    column_type: Option<impl Debug + Copy>,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    let indicator = truncated_indicator(column);
    if let Some(indicator) = indicator {
        return Err(truncation_error(
            source_name,
            max_str_len_env,
            col_index,
            column_name,
            column_type,
            indicator,
        )
        .into());
    }
    Ok(())
}

fn truncated_indicator(column: &AnySlice<'_>) -> Option<Indicator> {
    match column {
        AnySlice::Text(view) => view.has_truncated_values(),
        AnySlice::WText(view) => view.has_truncated_values(),
        AnySlice::Binary(view) => view.has_truncated_values(),
        _ => None,
    }
}

fn truncation_error(
    source_name: &'static str,
    max_str_len_env: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    column_type: Option<impl Debug + Copy>,
    indicator: Indicator,
) -> anyhow::Error {
    let column = column_description(col_index, column_name, column_type);
    match indicator {
        Indicator::Length(required_len) => anyhow!(
            "{source_name} {column} was truncated by the ODBC fetch buffer \
             ({required_len} bytes required); increase {max_str_len_env} or cast/substr \
             the column in the query"
        ),
        Indicator::NoTotal => anyhow!(
            "{source_name} {column} could not be fully fetched because the ODBC \
             driver did not report the value length (NoTotal); increasing {max_str_len_env} \
             may not help, so cast the column to a sized varchar(N) or varbinary(N) or substr \
             it in the query"
        ),
        other => anyhow!(
            "{source_name} {column} was truncated by the ODBC fetch buffer \
             ({other:?}); increase {max_str_len_env} or cast/substr the column in the query"
        ),
    }
}

fn column_description(
    col_index: usize,
    column_name: Option<&str>,
    column_type: Option<impl Debug + Copy>,
) -> String {
    let column_number = col_index + 1;
    match (column_name, column_type) {
        (Some(name), Some(ty)) => format!("column \"{name}\" (#{column_number}, {ty:?})"),
        (Some(name), None) => format!("column \"{name}\" (#{column_number})"),
        (None, Some(ty)) => format!("column {column_number} ({ty:?})"),
        (None, None) => format!("column {column_number}"),
    }
}

// A fetched ODBC batch cannot be borrowed across `fetch_next`, so the parser
// keeps a columnar snapshot instead of a row-major `Vec<Option<OdbcCell>>`.
// Primitive columns are copied compactly once per batch. Text, wide text, and
// binary values are owned only in their source column until the destination
// builder requests a `String` or `Vec<u8>`.
pub(crate) enum OdbcColumn {
    Bytes(Vec<Option<Vec<u8>>>),
    U8(Vec<u8>),
    I8(Vec<i8>),
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    Bool(Vec<bool>),
    Date(Vec<Date>),
    Time(Vec<Time>),
    Timestamp(Vec<Timestamp>),
    NullableU8(Vec<Option<u8>>),
    NullableI8(Vec<Option<i8>>),
    NullableI16(Vec<Option<i16>>),
    NullableI32(Vec<Option<i32>>),
    NullableI64(Vec<Option<i64>>),
    NullableF32(Vec<Option<f32>>),
    NullableF64(Vec<Option<f64>>),
    NullableBool(Vec<Option<bool>>),
    NullableDate(Vec<Option<Date>>),
    NullableTime(Vec<Option<Time>>),
    NullableTimestamp(Vec<Option<Timestamp>>),
    Unsupported,
}

macro_rules! ensure_column {
    ($method:ident, $variant:ident, $value:ty) => {
        fn $method(&mut self) -> &mut Vec<$value> {
            if !matches!(self, Self::$variant(_)) {
                *self = Self::$variant(Vec::new());
            }
            match self {
                Self::$variant(values) => values,
                _ => unreachable!(),
            }
        }
    };
}

impl OdbcColumn {
    #[cfg(feature = "dst_arrow")]
    fn append_piecewise_row(&mut self, row: &mut Self) -> anyhow::Result<()> {
        // Move the payload, retaining the one-row vector for the next fetch.
        match row {
            Self::Bytes(v) => self.ensure_bytes().append(v),
            Self::NullableU8(v) => self.ensure_nullable_u8().append(v),
            Self::NullableI8(v) => self.ensure_nullable_i8().append(v),
            Self::NullableI16(v) => self.ensure_nullable_i16().append(v),
            Self::NullableI32(v) => self.ensure_nullable_i32().append(v),
            Self::NullableI64(v) => self.ensure_nullable_i64().append(v),
            Self::NullableF32(v) => self.ensure_nullable_f32().append(v),
            Self::NullableF64(v) => self.ensure_nullable_f64().append(v),
            Self::NullableBool(v) => self.ensure_nullable_bool().append(v),
            Self::NullableDate(v) => self.ensure_nullable_date().append(v),
            Self::NullableTime(v) => self.ensure_nullable_time().append(v),
            Self::NullableTimestamp(v) => self.ensure_nullable_timestamp().append(v),
            _ => return Err(anyhow!("unsupported piecewise row buffer")),
        }
        Ok(())
    }

    fn replace_from_slice<E>(
        &mut self,
        column: AnySlice<'_>,
        nrows: usize,
        source_name: &'static str,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf16: bool,
    ) -> Result<(), E>
    where
        E: OdbcCoreError,
    {
        match column {
            AnySlice::Text(view) => {
                let values = self.ensure_bytes();
                fill_byte_column(values, nrows, |row_index| view.get(row_index));
            }
            AnySlice::WText(view) => {
                let values = self.ensure_bytes();
                values.resize_with(nrows, || None);
                for row_index in 0..nrows {
                    match view.get(row_index) {
                        Some(chars) => {
                            let slot = values[row_index].get_or_insert_with(Vec::new);
                            decode_utf16_to_utf8::<E>(
                                chars,
                                slot,
                                source_name,
                                col_index,
                                column_name,
                                row_index,
                                replace_invalid_utf16,
                            )?;
                        }
                        None => values[row_index] = None,
                    }
                }
            }
            AnySlice::Binary(view) => {
                let values = self.ensure_bytes();
                fill_byte_column(values, nrows, |row_index| view.get(row_index));
            }
            AnySlice::F64(values) => copy_slice(self.ensure_f64(), values, nrows),
            AnySlice::F32(values) => copy_slice(self.ensure_f32(), values, nrows),
            AnySlice::I8(values) => copy_slice(self.ensure_i8(), values, nrows),
            AnySlice::I16(values) => copy_slice(self.ensure_i16(), values, nrows),
            AnySlice::I32(values) => copy_slice(self.ensure_i32(), values, nrows),
            AnySlice::I64(values) => copy_slice(self.ensure_i64(), values, nrows),
            AnySlice::U8(values) => copy_slice(self.ensure_u8(), values, nrows),
            AnySlice::Bit(values) => fill_from_iter(
                self.ensure_bool(),
                values[..nrows].iter().copied().map(bit_to_bool),
            ),
            AnySlice::Date(values) => copy_slice(self.ensure_date(), values, nrows),
            AnySlice::Time(values) => copy_slice(self.ensure_time(), values, nrows),
            AnySlice::Timestamp(values) => copy_slice(self.ensure_timestamp(), values, nrows),
            AnySlice::NullableF64(values) => {
                fill_from_iter(
                    self.ensure_nullable_f64(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableF32(values) => {
                fill_from_iter(
                    self.ensure_nullable_f32(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableI8(values) => {
                fill_from_iter(
                    self.ensure_nullable_i8(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableI16(values) => {
                fill_from_iter(
                    self.ensure_nullable_i16(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableI32(values) => {
                fill_from_iter(
                    self.ensure_nullable_i32(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableI64(values) => {
                fill_from_iter(
                    self.ensure_nullable_i64(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableU8(values) => {
                fill_from_iter(
                    self.ensure_nullable_u8(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableBit(values) => {
                fill_from_iter(
                    self.ensure_nullable_bool(),
                    (0..nrows).map(|row| values.get(row).copied().map(bit_to_bool)),
                );
            }
            AnySlice::NullableDate(values) => {
                fill_from_iter(
                    self.ensure_nullable_date(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableTime(values) => {
                fill_from_iter(
                    self.ensure_nullable_time(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::NullableTimestamp(values) => {
                fill_from_iter(
                    self.ensure_nullable_timestamp(),
                    (0..nrows).map(|row| values.get(row).copied()),
                );
            }
            AnySlice::Numeric(_) | AnySlice::NullableNumeric(_) => *self = Self::Unsupported,
        }
        Ok(())
    }

    ensure_column!(ensure_bytes, Bytes, Option<Vec<u8>>);
    ensure_column!(ensure_u8, U8, u8);
    ensure_column!(ensure_i8, I8, i8);
    ensure_column!(ensure_i16, I16, i16);
    ensure_column!(ensure_i32, I32, i32);
    ensure_column!(ensure_i64, I64, i64);
    ensure_column!(ensure_f32, F32, f32);
    ensure_column!(ensure_f64, F64, f64);
    ensure_column!(ensure_bool, Bool, bool);
    ensure_column!(ensure_date, Date, Date);
    ensure_column!(ensure_time, Time, Time);
    ensure_column!(ensure_timestamp, Timestamp, Timestamp);
    ensure_column!(ensure_nullable_u8, NullableU8, Option<u8>);
    ensure_column!(ensure_nullable_i8, NullableI8, Option<i8>);
    ensure_column!(ensure_nullable_i16, NullableI16, Option<i16>);
    ensure_column!(ensure_nullable_i32, NullableI32, Option<i32>);
    ensure_column!(ensure_nullable_i64, NullableI64, Option<i64>);
    ensure_column!(ensure_nullable_f32, NullableF32, Option<f32>);
    ensure_column!(ensure_nullable_f64, NullableF64, Option<f64>);
    ensure_column!(ensure_nullable_bool, NullableBool, Option<bool>);
    ensure_column!(ensure_nullable_date, NullableDate, Option<Date>);
    ensure_column!(ensure_nullable_time, NullableTime, Option<Time>);
    ensure_column!(
        ensure_nullable_timestamp,
        NullableTimestamp,
        Option<Timestamp>
    );

    fn cell(&self, row_index: usize) -> Option<OdbcValue<'_>> {
        match self {
            Self::Bytes(values) => values
                .get(row_index)
                .and_then(Option::as_deref)
                .map(|bytes| OdbcValue::Bytes(Cow::Borrowed(bytes))),
            Self::U8(values) => values.get(row_index).copied().map(OdbcValue::U8),
            Self::I8(values) => values.get(row_index).copied().map(OdbcValue::I8),
            Self::I16(values) => values.get(row_index).copied().map(OdbcValue::I16),
            Self::I32(values) => values.get(row_index).copied().map(OdbcValue::I32),
            Self::I64(values) => values.get(row_index).copied().map(OdbcValue::I64),
            Self::F32(values) => values.get(row_index).copied().map(OdbcValue::F32),
            Self::F64(values) => values.get(row_index).copied().map(OdbcValue::F64),
            Self::Bool(values) => values.get(row_index).copied().map(OdbcValue::Bool),
            Self::Date(values) => values.get(row_index).copied().map(OdbcValue::Date),
            Self::Time(values) => values.get(row_index).copied().map(OdbcValue::Time),
            Self::Timestamp(values) => values.get(row_index).copied().map(OdbcValue::Timestamp),
            Self::NullableU8(values) => values.get(row_index).copied().flatten().map(OdbcValue::U8),
            Self::NullableI8(values) => values.get(row_index).copied().flatten().map(OdbcValue::I8),
            Self::NullableI16(values) => {
                values.get(row_index).copied().flatten().map(OdbcValue::I16)
            }
            Self::NullableI32(values) => {
                values.get(row_index).copied().flatten().map(OdbcValue::I32)
            }
            Self::NullableI64(values) => {
                values.get(row_index).copied().flatten().map(OdbcValue::I64)
            }
            Self::NullableF32(values) => {
                values.get(row_index).copied().flatten().map(OdbcValue::F32)
            }
            Self::NullableF64(values) => {
                values.get(row_index).copied().flatten().map(OdbcValue::F64)
            }
            Self::NullableBool(values) => values
                .get(row_index)
                .copied()
                .flatten()
                .map(OdbcValue::Bool),
            Self::NullableDate(values) => values
                .get(row_index)
                .copied()
                .flatten()
                .map(OdbcValue::Date),
            Self::NullableTime(values) => values
                .get(row_index)
                .copied()
                .flatten()
                .map(OdbcValue::Time),
            Self::NullableTimestamp(values) => values
                .get(row_index)
                .copied()
                .flatten()
                .map(OdbcValue::Timestamp),
            Self::Unsupported => None,
        }
    }

    pub(crate) fn bytes(&self, row_index: usize) -> Option<Option<&[u8]>> {
        match self {
            Self::Bytes(values) => Some(values.get(row_index).and_then(Option::as_deref)),
            Self::Unsupported => Some(None),
            _ => None,
        }
    }
}

fn copy_slice<T: Copy>(values: &mut Vec<T>, source: &[T], nrows: usize) {
    values.clear();
    values.extend_from_slice(&source[..nrows]);
}

pub(crate) fn decode_utf16_to_string<E>(
    chars: &[u16],
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    row_index: usize,
    replace_invalid_utf16: bool,
) -> Result<String, E>
where
    E: OdbcCoreError,
{
    let mut bytes = Vec::with_capacity(chars.len() * 2);
    decode_utf16_to_utf8::<E>(
        chars,
        &mut bytes,
        source_name,
        col_index,
        column_name,
        row_index,
        replace_invalid_utf16,
    )?;
    String::from_utf8(bytes).map_err(|err| E::parse_value(err.to_string(), "UTF-16 text"))
}

pub(crate) fn decode_utf8_to_string<'a, E>(
    bytes: &'a [u8],
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    row_index: usize,
    replace_invalid_utf8: bool,
) -> Result<Cow<'a, str>, E>
where
    E: OdbcCoreError,
{
    match std::str::from_utf8(bytes) {
        Ok(value) => Ok(Cow::Borrowed(value)),
        Err(error) if replace_invalid_utf8 => {
            let byte_offset = error.valid_up_to();
            let column = column_description(col_index, column_name, None::<()>);
            log::warn!(
                "{source_name} {column} row_index={row_index} contains invalid UTF-8 at \
                 byte_offset={byte_offset}; replacing invalid sequence with U+FFFD because \
                 replace_invalid_utf8=true"
            );
            Ok(String::from_utf8_lossy(bytes))
        }
        Err(error) => Err(E::invalid_utf8(
            source_name,
            column_name,
            row_index,
            error.valid_up_to(),
        )),
    }
}

pub(crate) fn decode_utf16_to_utf8<E>(
    chars: &[u16],
    output: &mut Vec<u8>,
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    row_index: usize,
    replace_invalid_utf16: bool,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    output.clear();
    let mut code_unit_index = 0;
    let mut warned = false;
    while code_unit_index < chars.len() {
        let unit = chars[code_unit_index];
        let decoded = if (0xD800..=0xDBFF).contains(&unit) {
            match chars.get(code_unit_index + 1).copied() {
                Some(next) if (0xDC00..=0xDFFF).contains(&next) => {
                    code_unit_index += 2;
                    let scalar =
                        0x10000 + ((((unit - 0xD800) as u32) << 10) | ((next - 0xDC00) as u32));
                    char::from_u32(scalar)
                }
                _ => {
                    handle_invalid_utf16::<E>(
                        source_name,
                        col_index,
                        column_name,
                        row_index,
                        code_unit_index,
                        unit,
                        replace_invalid_utf16,
                        &mut warned,
                    )?;
                    code_unit_index += 1;
                    Some(std::char::REPLACEMENT_CHARACTER)
                }
            }
        } else if (0xDC00..=0xDFFF).contains(&unit) {
            handle_invalid_utf16::<E>(
                source_name,
                col_index,
                column_name,
                row_index,
                code_unit_index,
                unit,
                replace_invalid_utf16,
                &mut warned,
            )?;
            code_unit_index += 1;
            Some(std::char::REPLACEMENT_CHARACTER)
        } else {
            code_unit_index += 1;
            char::from_u32(u32::from(unit))
        };

        if let Some(ch) = decoded {
            let mut bytes = [0; 4];
            output.extend_from_slice(ch.encode_utf8(&mut bytes).as_bytes());
        }
    }
    Ok(())
}

fn handle_invalid_utf16<E>(
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    row_index: usize,
    code_unit_index: usize,
    surrogate: u16,
    replace_invalid_utf16: bool,
    warned: &mut bool,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    let byte_offset = code_unit_index * 2;
    if replace_invalid_utf16 {
        if !*warned {
            let column = column_description(col_index, column_name, None::<()>);
            log::warn!(
                "{source_name} {column} row_index={row_index} contains invalid UTF-16 at \
                 byte_offset={byte_offset}; replacing invalid sequence with U+FFFD because \
                 replace_invalid_utf16=true"
            );
            *warned = true;
        }
        Ok(())
    } else {
        Err(E::invalid_utf16(
            source_name,
            column_name,
            row_index,
            byte_offset,
            surrogate,
        ))
    }
}

fn fill_from_iter<T>(values: &mut Vec<T>, source: impl IntoIterator<Item = T>) {
    values.clear();
    values.extend(source);
}

fn fill_byte_column<'a>(
    values: &mut Vec<Option<Vec<u8>>>,
    nrows: usize,
    mut get: impl FnMut(usize) -> Option<&'a [u8]>,
) {
    values.resize_with(nrows, || None);
    for row_index in 0..nrows {
        match get(row_index) {
            Some(bytes) => {
                let slot = values[row_index].get_or_insert_with(Vec::new);
                slot.clear();
                slot.extend_from_slice(bytes);
            }
            None => values[row_index] = None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum OdbcValue<'a> {
    // The parser's columnar batch path always yields `Borrowed` bytes. The
    // Arrow fallback may produce `Owned` bytes when converting WText rows.
    Bytes(Cow<'a, [u8]>),
    U8(u8),
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Bool(bool),
    Date(Date),
    Time(Time),
    Timestamp(Timestamp),
}

impl OdbcValue<'_> {
    #[allow(dead_code)]
    pub(crate) fn try_bytes(&self) -> Option<&[u8]> {
        match self {
            OdbcValue::Bytes(bytes) => Some(bytes.as_ref()),
            _ => None,
        }
    }

    pub(crate) fn to_utf8_string(&self) -> String {
        match self {
            OdbcValue::Bytes(bytes) => bytes_to_string(bytes.as_ref()),
            OdbcValue::U8(value) => value.to_string(),
            OdbcValue::I8(value) => value.to_string(),
            OdbcValue::I16(value) => value.to_string(),
            OdbcValue::I32(value) => value.to_string(),
            OdbcValue::I64(value) => value.to_string(),
            OdbcValue::F32(value) => value.to_string(),
            OdbcValue::F64(value) => value.to_string(),
            OdbcValue::Bool(value) => value.to_string(),
            OdbcValue::Date(value) => {
                format!("{:04}-{:02}-{:02}", value.year, value.month, value.day)
            }
            OdbcValue::Time(value) => {
                format!("{:02}:{:02}:{:02}", value.hour, value.minute, value.second)
            }
            OdbcValue::Timestamp(value) => format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:09}",
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.fraction
            ),
        }
    }
}

pub(crate) fn execute_query<E>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    execution_options: OdbcExecutionOptions,
) -> Result<OdbcCursor, E>
where
    E: OdbcCoreError,
{
    execute_query_with_pre_execution::<E>(source_name, conn, query, execution_options, None)
}

pub(crate) fn execute_query_with_pre_execution<E>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
) -> Result<OdbcCursor, E>
where
    E: OdbcCoreError,
{
    let connection = connect::<E>(source_name, conn, execution_options)?;
    execute_pre_execution_queries::<E>(
        source_name,
        &connection,
        execution_options,
        pre_execution_queries,
    )?;

    execute_cursor::<E>(source_name, connection, query, execution_options)
}

fn connect<E>(
    source_name: &'static str,
    conn: &str,
    execution_options: OdbcExecutionOptions,
) -> Result<Connection<'static>, E>
where
    E: OdbcCoreError,
{
    let env = shared_environment::<E>()?;
    match env.connect_with_connection_string(conn, execution_options.connection_options()) {
        Ok(connection) => Ok(connection),
        Err(error) => {
            if let Some(timeout_secs) = execution_options.login_timeout_secs {
                if is_odbc_timeout_error(&error) {
                    return Err(E::connection_timeout(
                        source_name,
                        timeout_secs,
                        odbc_error_message(&error),
                    ));
                }
            }
            Err(error.into())
        }
    }
}

fn execute_pre_execution_queries<E>(
    source_name: &'static str,
    connection: &Connection<'_>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    let Some(pre_execution_queries) = pre_execution_queries else {
        return Ok(());
    };

    for (idx, pre_query) in pre_execution_queries.iter().enumerate() {
        match connection.execute(pre_query.as_str(), (), execution_options.query_timeout_secs) {
            Ok(cursor) => drop(cursor),
            Err(error) => {
                if let Some(timeout_secs) = execution_options.query_timeout_secs {
                    if is_odbc_timeout_error(&error) {
                        return Err(E::query_timeout(
                            source_name,
                            pre_execution_query_context(idx, pre_query),
                            timeout_secs,
                            odbc_error_message(&error),
                        ));
                    }
                }
                return Err(anyhow!(
                    "{source_name} pre_execution_query[{idx}] failed for SQL {pre_query:?}: {}",
                    odbc_error_message(&error)
                )
                .into());
            }
        }
    }

    Ok(())
}

fn pre_execution_query_context(idx: usize, query: &str) -> String {
    format!("pre_execution_query[{idx}]: {query}")
}

fn execute_cursor<E>(
    source_name: &'static str,
    connection: Connection<'static>,
    query: &str,
    execution_options: OdbcExecutionOptions,
) -> Result<OdbcCursor, E>
where
    E: OdbcCoreError,
{
    match connection.into_cursor(query, (), execution_options.query_timeout_secs) {
        Ok(Some(cursor)) => Ok(cursor),
        Ok(None) => Err(E::no_result_set(query.to_string())),
        Err(error_with_connection) => {
            let error = error_with_connection.error;
            if let Some(timeout_secs) = execution_options.query_timeout_secs {
                if is_odbc_timeout_error(&error) {
                    return Err(E::query_timeout(
                        source_name,
                        query.to_string(),
                        timeout_secs,
                        odbc_error_message(&error),
                    ));
                }
            }
            Err(error.into())
        }
    }
}

fn odbc_error_message(error: &odbc_api::Error) -> String {
    let display = error.to_string();
    let debug = format!("{error:?}");
    if debug == display {
        display
    } else {
        format!("{display}; {debug}")
    }
}

fn is_odbc_timeout_error(error: &odbc_api::Error) -> bool {
    is_odbc_timeout_message(&odbc_error_message(error))
}

fn is_odbc_timeout_message(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("hyt00")
        || message.contains("hyt01")
        || message.contains("timeout")
        || message.contains("timed out")
}

pub(crate) fn shared_environment<E>() -> Result<&'static Environment, E>
where
    E: OdbcCoreError,
{
    Ok(environment()?)
}

pub(crate) struct OdbcMetadata<T> {
    pub(crate) names: Vec<String>,
    pub(crate) schema: Vec<T>,
    pub(crate) column_buffer_max_lens: Vec<usize>,
    pub(crate) data_types: Vec<DataType>,
}

// Preallocate so the statement timeout applies before SQLPrepare as well as
// SQLNumResultCols and SQLDescribeCol. Connection::prepare allocates internally.
fn describe_prepared(
    connection: &Connection<'_>,
    query: &str,
    timeout: Option<usize>,
) -> Result<Option<Vec<odbc_api::ColumnDescription>>, odbc_api::Error> {
    use odbc_api::handles::{AsStatementRef, SqlText, Statement};
    let mut stmt = connection.preallocate()?;
    if let Some(seconds) = timeout {
        stmt.set_query_timeout_sec(seconds)?;
    }
    let mut handle = stmt.as_stmt_ref();
    probe_columns(
        &mut handle,
        |s| {
            s.prepare(&SqlText::new(query))
                .into_result_without_logging(s)
        },
        |s| s.num_result_cols().into_result_without_logging(s),
        |s, i| {
            let mut col = odbc_api::ColumnDescription::default();
            s.describe_col(i, &mut col).into_result_without_logging(s)?;
            Ok(col)
        },
    )
}

fn probe_columns<S, C>(
    stmt: &mut S,
    prepare: impl FnOnce(&mut S) -> Result<(), odbc_api::Error>,
    count: impl FnOnce(&mut S) -> Result<i16, odbc_api::Error>,
    mut describe: impl FnMut(&mut S, u16) -> Result<C, odbc_api::Error>,
) -> Result<Option<Vec<C>>, odbc_api::Error> {
    let attempt = || {
        prepare(stmt)?;
        let n = count(stmt)?;
        if n <= 0 {
            return Ok(None);
        }
        (1..=n as u16)
            .map(|i| describe(stmt, i))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    };
    match attempt() {
        Err(e) if is_odbc_timeout_error(&e) => Err(e),
        Err(_) | Ok(None) => {
            log::debug!("ODBC metadata: execute fallback");
            Ok(None)
        }
        Ok(cols) => {
            log::debug!("ODBC metadata: prepared description");
            Ok(cols)
        }
    }
}

pub(crate) fn fetch_metadata_with_data_types<T, E, F>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    default_max_len: usize,
    connection_limiter: &Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
    map_type: F,
) -> Result<OdbcMetadata<T>, E>
where
    E: OdbcCoreError,
    T: OdbcTypePolicy,
    F: Fn(DataType, Nullability, &str) -> Result<T, E>,
{
    let _connection_permit = connection_limiter.acquire();
    let connection = connect::<E>(source_name, conn, execution_options)?;
    execute_pre_execution_queries::<E>(
        source_name,
        &connection,
        execution_options,
        pre_execution_queries,
    )?;
    match describe_prepared(&connection, query, execution_options.query_timeout_secs) {
        Ok(Some(cols)) => {
            return build_metadata(
                cols.len(),
                default_max_len,
                map_type,
                cols.into_iter().map(|col| {
                    let name = col
                        .name_to_string()
                        .map_err(|_| anyhow!("invalid ODBC column name"))?;
                    Ok((name, col.data_type, col.nullability))
                }),
            );
        }
        Err(error) => {
            if let Some(seconds) = execution_options.query_timeout_secs {
                if is_odbc_timeout_error(&error) {
                    return Err(E::query_timeout(
                        source_name,
                        query.to_owned(),
                        seconds,
                        odbc_error_message(&error),
                    ));
                }
            }
            return Err(error.into());
        }
        Ok(None) => {}
    }
    let mut cursor = execute_cursor::<E>(source_name, connection, query, execution_options)?;
    fetch_metadata_from_cursor::<T, E, F>(&mut cursor, default_max_len, map_type)
}

fn fetch_metadata_from_cursor<T, E, F>(
    cursor: &mut OdbcCursor,
    default_max_len: usize,
    map_type: F,
) -> Result<OdbcMetadata<T>, E>
where
    E: OdbcCoreError,
    T: OdbcTypePolicy,
    F: Fn(DataType, Nullability, &str) -> Result<T, E>,
{
    let ncols = cursor.num_result_cols()?;
    if ncols < 0 {
        return Err(anyhow!("ODBC returned negative column count: {}", ncols).into());
    }

    let ncols = u16::try_from(ncols).map_err(|_| {
        anyhow!(
            "ODBC returned too many columns for u16 metadata index: {}",
            ncols
        )
    })?;
    build_metadata(
        ncols as usize,
        default_max_len,
        map_type,
        (1..=ncols).map(|col| {
            let column_name = cursor.col_name(col)?;
            let data_type = cursor.col_data_type(col)?;
            // IBM CLI can return the timestamp display width for SQL_DESC_PRECISION.
            // SQLDescribeCol provides the fractional digits and nullability for this
            // same cursor, without executing a separate metadata query. Do not
            // clamp a real high-precision timestamp to fit Arrow microseconds.
            let (data_type, nullability) =
                if matches!(data_type, DataType::Timestamp { precision: 19.. }) {
                    let mut description = odbc_api::ColumnDescription::default();
                    cursor.describe_col(col, &mut description)?;
                    if !matches!(description.data_type, DataType::Timestamp { .. }) {
                        return Err(anyhow!("inconsistent ODBC timestamp metadata").into());
                    }
                    (description.data_type, description.nullability)
                } else {
                    (data_type, cursor.col_nullability(col)?)
                };
            Ok((column_name, data_type, nullability))
        }),
    )
}

fn build_metadata<T, E, F>(
    ncols: usize,
    default_max_len: usize,
    map_type: F,
    columns: impl Iterator<Item = Result<(String, DataType, Nullability), E>>,
) -> Result<OdbcMetadata<T>, E>
where
    E: OdbcCoreError,
    T: OdbcTypePolicy,
    F: Fn(DataType, Nullability, &str) -> Result<T, E>,
{
    let mut names = Vec::with_capacity(ncols);
    let mut schema = Vec::with_capacity(ncols);
    let mut buffer_max_lens = Vec::with_capacity(ncols);
    let mut data_types = Vec::with_capacity(ncols);
    for col in columns {
        let (column_name, data_type, nullability) = col?;
        let ty = map_type(data_type, nullability, &column_name)?;
        buffer_max_lens.push(ty.buffer_max_len(data_type, default_max_len));
        schema.push(ty);
        names.push(column_name);
        data_types.push(data_type);
    }

    Ok(OdbcMetadata {
        names,
        schema,
        column_buffer_max_lens: buffer_max_lens,
        data_types,
    })
}

pub(crate) fn fetch_count_query<E>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    connection_limiter: &Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
) -> Result<usize, E>
where
    E: OdbcCoreError,
{
    let _connection_permit = connection_limiter.acquire();
    let mut cursor = execute_query::<E>(source_name, conn, query, execution_options)?;
    let buffer = TextRowSet::for_cursor(1, &mut cursor, Some(64))?;
    let mut cursor = cursor.bind_buffer(buffer)?;
    let batch = cursor
        .fetch_with_truncation_check(true)?
        .ok_or_else(E::get_nrows_failed)?;
    let raw_value = batch.at(0, 0).ok_or_else(E::get_nrows_failed)?;
    let parsed_value = parse_i64_with_ty::<E>(raw_value, "usize")?;
    Ok(usize::try_from(parsed_value)
        .map_err(|_| E::parse_value(bytes_to_string(raw_value), "usize"))?)
}

pub(crate) fn fetch_i64_pair<E>(
    conn: &str,
    query: &str,
    source_name: &'static str,
    column_name: &str,
    execution_options: OdbcExecutionOptions,
    pre: Option<&[String]>,
) -> Result<(i64, i64), E>
where
    E: OdbcCoreError,
{
    let connection_limiter = OdbcConnectionLimiter::new(1);
    let _connection_permit = connection_limiter.acquire();
    let mut cursor =
        execute_query_with_pre_execution::<E>(source_name, conn, query, execution_options, pre)?;
    let buffer = TextRowSet::for_cursor(1, &mut cursor, Some(128))?;
    let mut cursor = cursor.bind_buffer(buffer)?;
    let batch = cursor
        .fetch_with_truncation_check(true)?
        .ok_or_else(E::get_nrows_failed)?;
    let min = parse_partition_bound::<E>(batch.at(0, 0), source_name, column_name, "min")?;
    let max = parse_partition_bound::<E>(batch.at(1, 0), source_name, column_name, "max")?;
    Ok((min, max))
}

#[allow(dead_code)]
pub(crate) fn odbc_cell_from_column(
    column: AnySlice<'_>,
    row_index: usize,
) -> Option<OdbcValue<'_>> {
    match column {
        AnySlice::Text(view) => view
            .get(row_index)
            .map(|bytes| OdbcValue::Bytes(Cow::Borrowed(bytes))),
        AnySlice::WText(view) => view.get(row_index).map(|chars| {
            OdbcValue::Bytes(Cow::Owned(String::from_utf16_lossy(chars).into_bytes()))
        }),
        AnySlice::Binary(view) => view
            .get(row_index)
            .map(|bytes| OdbcValue::Bytes(Cow::Borrowed(bytes))),
        AnySlice::F64(values) => Some(OdbcValue::F64(values[row_index])),
        AnySlice::F32(values) => Some(OdbcValue::F32(values[row_index])),
        AnySlice::I8(values) => Some(OdbcValue::I8(values[row_index])),
        AnySlice::I16(values) => Some(OdbcValue::I16(values[row_index])),
        AnySlice::I32(values) => Some(OdbcValue::I32(values[row_index])),
        AnySlice::I64(values) => Some(OdbcValue::I64(values[row_index])),
        AnySlice::U8(values) => Some(OdbcValue::U8(values[row_index])),
        AnySlice::Bit(values) => Some(OdbcValue::Bool(bit_to_bool(values[row_index]))),
        AnySlice::Date(values) => Some(OdbcValue::Date(values[row_index])),
        AnySlice::Time(values) => Some(OdbcValue::Time(values[row_index])),
        AnySlice::Timestamp(values) => Some(OdbcValue::Timestamp(values[row_index])),
        AnySlice::NullableF64(values) => values.get(row_index).copied().map(OdbcValue::F64),
        AnySlice::NullableF32(values) => values.get(row_index).copied().map(OdbcValue::F32),
        AnySlice::NullableI8(values) => values.get(row_index).copied().map(OdbcValue::I8),
        AnySlice::NullableI16(values) => values.get(row_index).copied().map(OdbcValue::I16),
        AnySlice::NullableI32(values) => values.get(row_index).copied().map(OdbcValue::I32),
        AnySlice::NullableI64(values) => values.get(row_index).copied().map(OdbcValue::I64),
        AnySlice::NullableU8(values) => values.get(row_index).copied().map(OdbcValue::U8),
        AnySlice::NullableBit(values) => values
            .get(row_index)
            .copied()
            .map(bit_to_bool)
            .map(OdbcValue::Bool),
        AnySlice::NullableDate(values) => values.get(row_index).copied().map(OdbcValue::Date),
        AnySlice::NullableTime(values) => values.get(row_index).copied().map(OdbcValue::Time),
        AnySlice::NullableTimestamp(values) => {
            values.get(row_index).copied().map(OdbcValue::Timestamp)
        }
        AnySlice::Numeric(_) | AnySlice::NullableNumeric(_) => None,
    }
}

pub(crate) fn bit_to_bool(value: Bit) -> bool {
    value.0 != 0
}

pub(crate) fn parse_bool<E>(bytes: &[u8]) -> Result<bool, E>
where
    E: OdbcCoreError,
{
    match trim_ascii(bytes) {
        b"1" => Ok(true),
        b"0" => Ok(false),
        value if eq_ascii_ignore_case(value, b"true") => Ok(true),
        value if eq_ascii_ignore_case(value, b"false") => Ok(false),
        _ => Err(E::parse_value(bytes_to_string(bytes), "bool")),
    }
}

pub(crate) fn cell_u8<E>(cell: OdbcValue<'_>) -> Result<u8, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::U8(value) => Ok(*value),
        OdbcValue::I8(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I16(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I32(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::I64(value) => u8::try_from(*value).map_err(|_| cell_parse_error(&cell, "u8")),
        OdbcValue::Bytes(bytes) => parse_u8(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "u8")),
    }
}

pub(crate) fn cell_i16<E>(cell: OdbcValue<'_>) -> Result<i16, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i16::from(*value)),
        OdbcValue::U8(value) => Ok(i16::from(*value)),
        OdbcValue::I16(value) => Ok(*value),
        OdbcValue::I32(value) => i16::try_from(*value).map_err(|_| cell_parse_error(&cell, "i16")),
        OdbcValue::I64(value) => i16::try_from(*value).map_err(|_| cell_parse_error(&cell, "i16")),
        OdbcValue::Bytes(bytes) => parse_i16(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i16")),
    }
}

pub(crate) fn cell_i32<E>(cell: OdbcValue<'_>) -> Result<i32, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i32::from(*value)),
        OdbcValue::U8(value) => Ok(i32::from(*value)),
        OdbcValue::I16(value) => Ok(i32::from(*value)),
        OdbcValue::I32(value) => Ok(*value),
        OdbcValue::I64(value) => i32::try_from(*value).map_err(|_| cell_parse_error(&cell, "i32")),
        OdbcValue::Bytes(bytes) => parse_i32(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i32")),
    }
}

pub(crate) fn cell_i64<E>(cell: OdbcValue<'_>) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::I8(value) => Ok(i64::from(*value)),
        OdbcValue::U8(value) => Ok(i64::from(*value)),
        OdbcValue::I16(value) => Ok(i64::from(*value)),
        OdbcValue::I32(value) => Ok(i64::from(*value)),
        OdbcValue::I64(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_i64(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "i64")),
    }
}

pub(crate) fn cell_f32<E>(cell: OdbcValue<'_>) -> Result<f32, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::F32(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_f32(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "f32")),
    }
}

pub(crate) fn cell_f64<E>(cell: OdbcValue<'_>) -> Result<f64, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::F32(value) => Ok(f64::from(*value)),
        OdbcValue::F64(value) => Ok(*value),
        OdbcValue::Bytes(bytes) => parse_f64(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "f64")),
    }
}

pub(crate) fn cell_bool<E>(cell: OdbcValue<'_>) -> Result<bool, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Bool(value) => Ok(*value),
        OdbcValue::U8(value) => Ok(*value != 0),
        OdbcValue::I8(value) => Ok(*value != 0),
        OdbcValue::I16(value) => Ok(*value != 0),
        OdbcValue::I32(value) => Ok(*value != 0),
        OdbcValue::I64(value) => Ok(*value != 0),
        OdbcValue::Bytes(bytes) => parse_bool(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "bool")),
    }
}

#[allow(dead_code)]
pub(crate) fn cell_date<E>(cell: OdbcValue<'_>) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Date(value) => odbc_date_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_date(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveDate")),
    }
}

#[allow(dead_code)]
pub(crate) fn cell_time<E>(cell: OdbcValue<'_>) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Time(value) => odbc_time_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_time(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveTime")),
    }
}

#[allow(dead_code)]
pub(crate) fn cell_timestamp<E>(cell: OdbcValue<'_>) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    match &cell {
        OdbcValue::Timestamp(value) => odbc_timestamp_to_naive(*value),
        OdbcValue::Bytes(bytes) => parse_timestamp(bytes.as_ref()),
        _ => Err(cell_parse_error(&cell, "NaiveDateTime")),
    }
}

fn cell_parse_error<E>(cell: &OdbcValue<'_>, ty: &'static str) -> E
where
    E: OdbcCoreError,
{
    E::parse_value(cell.to_utf8_string(), ty)
}

#[allow(dead_code)]
pub(crate) fn odbc_date_to_naive<E>(value: Date) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    NaiveDate::from_ymd_opt(value.year.into(), value.month.into(), value.day.into()).ok_or_else(
        || {
            E::parse_value(
                format!("{:04}-{:02}-{:02}", value.year, value.month, value.day),
                "NaiveDate",
            )
        },
    )
}

#[allow(dead_code)]
pub(crate) fn odbc_time_to_naive<E>(value: Time) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    NaiveTime::from_hms_opt(value.hour.into(), value.minute.into(), value.second.into()).ok_or_else(
        || {
            E::parse_value(
                format!("{:02}:{:02}:{:02}", value.hour, value.minute, value.second),
                "NaiveTime",
            )
        },
    )
}

#[allow(dead_code)]
pub(crate) fn odbc_timestamp_to_naive<E>(value: Timestamp) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    let date = odbc_date_to_naive::<E>(Date {
        year: value.year,
        month: value.month,
        day: value.day,
    })?;
    if value.fraction % 1000 != 0 {
        return Err(anyhow!("ODBC timestamp exceeds microsecond precision").into());
    }
    date.and_hms_nano_opt(
        value.hour.into(),
        value.minute.into(),
        value.second.into(),
        value.fraction,
    )
    .ok_or_else(|| {
        E::parse_value(
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:09}",
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.fraction
            ),
            "NaiveDateTime",
        )
    })
}

pub(crate) fn parse_u8<E>(bytes: &[u8]) -> Result<u8, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "u8")?;
    u8::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "u8"))
}

pub(crate) fn parse_i16<E>(bytes: &[u8]) -> Result<i16, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "i16")?;
    i16::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "i16"))
}

pub(crate) fn parse_i32<E>(bytes: &[u8]) -> Result<i32, E>
where
    E: OdbcCoreError,
{
    let value = parse_i64_with_ty::<E>(bytes, "i32")?;
    i32::try_from(value).map_err(|_| E::parse_value(bytes_to_string(bytes), "i32"))
}

pub(crate) fn parse_i64<E>(bytes: &[u8]) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    parse_i64_with_ty::<E>(bytes, "i64")
}

pub(crate) fn parse_f32<E>(bytes: &[u8]) -> Result<f32, E>
where
    E: OdbcCoreError,
{
    Ok(bytes_to_str::<E>(trim_ascii(bytes), "f32")?.parse::<f32>()?)
}

pub(crate) fn parse_f64<E>(bytes: &[u8]) -> Result<f64, E>
where
    E: OdbcCoreError,
{
    Ok(bytes_to_str::<E>(trim_ascii(bytes), "f64")?.parse::<f64>()?)
}

pub(crate) fn decimal_metadata(precision: usize, scale: i16) -> anyhow::Result<(u8, i8)> {
    if !(1..=38).contains(&precision) || scale < 0 || scale as usize > precision {
        return Err(anyhow!(
            "unsupported ODBC Decimal128 precision {precision} and scale {scale}"
        ));
    }
    Ok((precision as u8, scale as i8))
}

pub(crate) fn parse_decimal<E>(bytes: &[u8]) -> Result<Decimal, E>
where
    E: OdbcCoreError,
{
    Ok(Decimal::from_str_exact(bytes_to_str::<E>(
        trim_ascii(bytes),
        "Decimal",
    )?)?)
}

/// Parses plain decimal text (`[+-]digits[.digits]`) into the `i128` mantissa of
/// an Arrow `Decimal128(precision, scale)` value without going through
/// `rust_decimal`, which is limited to 28 significant digits.
///
/// Values are never rounded: extra fraction digits beyond `scale` must be zeros,
/// and the integer part must fit in `precision - scale` digits.
pub(crate) fn parse_decimal_mantissa<E>(bytes: &[u8], precision: u8, scale: u8) -> Result<i128, E>
where
    E: OdbcCoreError,
{
    let invalid = |reason: &str| E::parse_value(reason.to_owned(), "Decimal128");
    if precision == 0 || precision > 38 || scale > precision {
        return Err(invalid("unsupported Decimal128 precision/scale"));
    }

    let text = trim_ascii(bytes);
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    };
    let (int_part, frac_part) = match digits.iter().position(|b| *b == b'.') {
        Some(dot) => (&digits[..dot], &digits[dot + 1..]),
        None => (digits, &digits[..0]),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.iter().all(u8::is_ascii_digit)
        || !frac_part.iter().all(u8::is_ascii_digit)
    {
        return Err(invalid("not a plain decimal number"));
    }

    let scale = usize::from(scale);
    let (kept_frac, extra_frac) = frac_part.split_at(frac_part.len().min(scale));
    if extra_frac.iter().any(|b| *b != b'0') {
        return Err(invalid("more fraction digits than the column scale"));
    }
    let int_digits = match int_part.iter().position(|b| *b != b'0') {
        Some(first) => &int_part[first..],
        None => &int_part[..0],
    };
    if int_digits.len() > usize::from(precision) - scale {
        return Err(invalid(
            "more integer digits than the column precision allows",
        ));
    }

    // At most 38 digits in total, so this cannot overflow i128.
    let mut mantissa: i128 = 0;
    for digit in int_digits
        .iter()
        .chain(kept_frac)
        .chain(std::iter::repeat(&b'0').take(scale - kept_frac.len()))
    {
        mantissa = mantissa * 10 + i128::from(digit - b'0');
    }
    Ok(if negative { -mantissa } else { mantissa })
}

pub(crate) fn parse_date<E>(bytes: &[u8]) -> Result<NaiveDate, E>
where
    E: OdbcCoreError,
{
    Ok(NaiveDate::parse_from_str(
        bytes_to_str::<E>(trim_ascii(bytes), "NaiveDate")?,
        "%Y-%m-%d",
    )?)
}

fn check_microseconds<E: OdbcCoreError>(s: &str) -> Result<(), E> {
    if let Some((_, fraction)) = s.split_once('.') {
        if fraction.as_bytes().iter().skip(6).any(|&c| c != b'0') {
            return Err(anyhow!("ODBC time exceeds microsecond precision").into());
        }
    }
    Ok(())
}

pub(crate) fn parse_time<E>(bytes: &[u8]) -> Result<NaiveTime, E>
where
    E: OdbcCoreError,
{
    let s = bytes_to_str::<E>(trim_ascii(bytes), "NaiveTime")?;
    check_microseconds::<E>(s)?;
    NaiveTime::parse_from_str(s, "%H:%M:%S%.f")
        .or_else(|_| NaiveTime::parse_from_str(s, "%H:%M:%S"))
        .map_err(E::from)
}

pub(crate) fn parse_timestamp<E>(bytes: &[u8]) -> Result<NaiveDateTime, E>
where
    E: OdbcCoreError,
{
    let s = bytes_to_str::<E>(trim_ascii(bytes), "NaiveDateTime")?;
    check_microseconds::<E>(s)?;
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
        .map_err(E::from)
}

fn parse_partition_bound<E>(
    value: Option<&[u8]>,
    source_name: &'static str,
    column_name: &str,
    bound_name: &'static str,
) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    match value {
        Some(value) => parse_partition_value::<E>(value, source_name, column_name, bound_name),
        None => Err(E::invalid_partition_bound(
            source_name,
            column_name,
            bound_name,
            "NULL".to_string(),
            "partition range query returned NULL",
        )),
    }
}

fn parse_partition_value<E>(
    value: &[u8],
    source_name: &'static str,
    column_name: &str,
    bound_name: &'static str,
) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    let trimmed = trim_ascii(value);
    if trimmed.is_empty() {
        return Err(E::invalid_partition_bound(
            source_name,
            column_name,
            bound_name,
            bytes_to_string(trimmed),
            "partition range query returned an empty value",
        ));
    }

    if let Ok(value) = parse_i64_with_ty::<E>(trimmed, "partition range") {
        return Ok(value);
    }

    let value = bytes_to_string(trimmed);
    let has_decimal_marker = trimmed
        .iter()
        .copied()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'));
    let uses_numeric_notation = trimmed
        .iter()
        .copied()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'+' | b'-' | b'.' | b'e' | b'E'));
    let reason = if has_decimal_marker && uses_numeric_notation {
        "partition range must be an i64 integer; decimal or fractional bounds are not supported"
    } else {
        "partition range value is not a valid i64 integer"
    };
    Err(E::invalid_partition_bound(
        source_name,
        column_name,
        bound_name,
        value,
        reason,
    ))
}

pub(crate) fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name).ok()?.parse().ok()
}

pub(crate) fn env_u32(name: &str) -> Option<u32> {
    std::env::var(name).ok()?.parse().ok()
}

pub(crate) fn env_bool(name: &str) -> Option<bool> {
    match std::env::var(name).ok()?.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn env_lob_strategy(name: &str) -> Option<OdbcLobStrategy> {
    std::env::var(name)
        .ok()
        .and_then(|value| OdbcLobStrategy::parse(&value).ok())
}

pub(crate) fn lob_strategy_from_params(
    params: Option<&[(String, String)]>,
    default: OdbcLobStrategy,
) -> Result<OdbcLobStrategy, anyhow::Error> {
    params
        .and_then(|params| {
            crate::sources::odbc_common::param_value(
                params,
                crate::sources::odbc_common::LOB_STRATEGY_PARAM,
            )
        })
        .map(OdbcLobStrategy::parse)
        .transpose()
        .map(|value| value.unwrap_or(default))
}

pub(crate) fn unknown_odbc_type_error(
    source_name: &'static str,
    fallback_env: &'static str,
    column_name: &str,
    data_type: DataType,
    nullability: Nullability,
) -> anyhow::Error {
    anyhow!(
        "Unsupported ODBC type for source={source_name} column_name={column_name} \
         odbc_type_code={} column_size={:?} decimal_digits={} nullability={:?}. \
         Set {fallback_env}=true to fallback unknown/vendor-specific ODBC types to VARCHAR.",
        data_type.data_type().0,
        data_type.column_size().map(NonZeroUsize::get),
        data_type.decimal_digits(),
        nullability
    )
}

pub(crate) fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|idx| idx + 1)
        .unwrap_or(start);
    &bytes[start..end]
}

pub(crate) fn bytes_to_string(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

pub(crate) fn bytes_to_str<'a, E>(bytes: &'a [u8], ty: &'static str) -> Result<&'a str, E>
where
    E: OdbcCoreError,
{
    std::str::from_utf8(bytes).map_err(|_| E::parse_value(bytes_to_string(bytes), ty))
}

pub(crate) fn eq_ascii_ignore_case(left: &[u8], right: &[u8]) -> bool {
    left.eq_ignore_ascii_case(right)
}

pub(crate) fn parse_i64_with_ty<E>(bytes: &[u8], ty: &'static str) -> Result<i64, E>
where
    E: OdbcCoreError,
{
    let bytes = trim_ascii(bytes);
    if bytes.is_empty() {
        return Err(E::parse_value(String::new(), ty));
    }

    let (negative, digits) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        b'+' => (false, &bytes[1..]),
        _ => (false, bytes),
    };
    if digits.is_empty() {
        return Err(E::parse_value(bytes_to_string(bytes), ty));
    }

    let mut value = 0i64;
    for &byte in digits {
        if !byte.is_ascii_digit() {
            return Err(E::parse_value(bytes_to_string(bytes), ty));
        }
        let digit = i64::from(byte - b'0');
        value = if negative {
            value
                .checked_mul(10)
                .and_then(|value| value.checked_sub(digit))
        } else {
            value
                .checked_mul(10)
                .and_then(|value| value.checked_add(digit))
        }
        .ok_or_else(|| E::parse_value(bytes_to_string(bytes), ty))?;
    }

    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, thread, time::Duration};

    #[derive(Copy, Clone, Debug)]
    enum TestType {
        Text,
        Binary,
        WText,
        I32,
    }

    impl TypeSystem for TestType {}

    impl OdbcTypePolicy for TestType {
        fn source_name() -> &'static str {
            "Test"
        }

        fn max_str_len_env() -> &'static str {
            "TEST_MAX_STR_LEN"
        }

        fn nullable(self) -> bool {
            false
        }

        fn buffer_desc(self, max_str_len: usize) -> BufferDesc {
            match self {
                Self::Text => BufferDesc::Text { max_str_len },
                Self::Binary => BufferDesc::Binary {
                    max_bytes: max_str_len,
                },
                Self::WText => BufferDesc::WText { max_str_len },
                Self::I32 => BufferDesc::I32 { nullable: false },
            }
        }
    }

    #[cfg(feature = "dst_arrow")]
    impl OdbcArrowPolicy for TestType {
        fn arrow_type(self) -> ArrowTypeSystem {
            ArrowTypeSystem::LargeUtf8(false)
        }

        fn arrow_data_type(self) -> ArrowDataType {
            ArrowDataType::LargeUtf8
        }

        fn build_arrow_array<E: OdbcCoreError>(
            self,
            _column: AnySlice<'_>,
            _nrows: usize,
            _col_index: usize,
            _column_name: Option<&str>,
            _replace_invalid_utf16: bool,
            _replace_invalid_utf8: bool,
        ) -> Result<ArrayRef, E> {
            unreachable!("stream lifecycle tests do not build arrays")
        }

        fn build_arrow_array_from_owned<E: OdbcCoreError>(
            self,
            _column: &OdbcColumn,
            _nrows: usize,
            _col_index: usize,
            _column_name: Option<&str>,
            _replace_invalid_utf8: bool,
        ) -> Result<ArrayRef, E> {
            unreachable!("stream lifecycle tests do not build arrays")
        }
    }

    #[allow(dead_code)]
    #[derive(Debug)]
    enum TestError {
        ParseValue {
            value: String,
            ty: &'static str,
        },
        ConnectionTimeout {
            source_name: &'static str,
            timeout_secs: u32,
            cause: String,
        },
        QueryTimeout {
            source_name: &'static str,
            query: String,
            timeout_secs: usize,
            cause: String,
        },
        InvalidPartitionBound {
            source_name: &'static str,
            column_name: String,
            bound_name: &'static str,
            value: String,
            reason: &'static str,
        },
        InvalidUtf16 {
            source_name: &'static str,
            column_name: String,
            row_index: usize,
            byte_offset: usize,
            surrogate: u16,
        },
        InvalidUtf8 {
            source_name: &'static str,
            column_name: String,
            row_index: usize,
            byte_offset: usize,
        },
        Other(String),
    }

    impl OdbcCoreError for TestError {
        fn get_nrows_failed() -> Self {
            Self::Other("get nrows failed".to_string())
        }

        fn no_result_set(query: String) -> Self {
            Self::Other(format!("no result set: {query}"))
        }

        fn parse_value(value: String, ty: &'static str) -> Self {
            Self::ParseValue { value, ty }
        }

        fn connection_timeout(source_name: &'static str, timeout_secs: u32, cause: String) -> Self {
            Self::ConnectionTimeout {
                source_name,
                timeout_secs,
                cause,
            }
        }

        fn query_timeout(
            source_name: &'static str,
            query: String,
            timeout_secs: usize,
            cause: String,
        ) -> Self {
            Self::QueryTimeout {
                source_name,
                query,
                timeout_secs,
                cause,
            }
        }

        fn invalid_partition_bound(
            source_name: &'static str,
            column_name: &str,
            bound_name: &'static str,
            value: String,
            reason: &'static str,
        ) -> Self {
            Self::InvalidPartitionBound {
                source_name,
                column_name: column_name.to_string(),
                bound_name,
                value,
                reason,
            }
        }

        fn invalid_utf16(
            source_name: &'static str,
            column_name: Option<&str>,
            row_index: usize,
            byte_offset: usize,
            surrogate: u16,
        ) -> Self {
            Self::InvalidUtf16 {
                source_name,
                column_name: column_name.unwrap_or("<unknown>").to_string(),
                row_index,
                byte_offset,
                surrogate,
            }
        }

        fn invalid_utf8(
            source_name: &'static str,
            column_name: Option<&str>,
            row_index: usize,
            byte_offset: usize,
        ) -> Self {
            Self::InvalidUtf8 {
                source_name,
                column_name: column_name.unwrap_or("<unknown>").to_string(),
                row_index,
                byte_offset,
            }
        }
    }

    impl From<ConnectorXError> for TestError {
        fn from(value: ConnectorXError) -> Self {
            Self::Other(value.to_string())
        }
    }

    impl From<odbc_api::Error> for TestError {
        fn from(value: odbc_api::Error) -> Self {
            Self::Other(value.to_string())
        }
    }

    impl From<anyhow::Error> for TestError {
        fn from(value: anyhow::Error) -> Self {
            Self::Other(value.to_string())
        }
    }

    impl From<ParseFloatError> for TestError {
        fn from(value: ParseFloatError) -> Self {
            Self::Other(value.to_string())
        }
    }

    impl From<DecimalParseError> for TestError {
        fn from(value: DecimalParseError) -> Self {
            Self::Other(value.to_string())
        }
    }

    impl From<chrono::ParseError> for TestError {
        fn from(value: chrono::ParseError) -> Self {
            Self::Other(value.to_string())
        }
    }

    fn parse_value_error<T>(result: Result<T, TestError>) -> (String, &'static str) {
        match result {
            Err(TestError::ParseValue { value, ty }) => (value, ty),
            Err(TestError::ConnectionTimeout { .. }) => {
                panic!("unexpected connection timeout error")
            }
            Err(TestError::QueryTimeout { .. }) => panic!("unexpected query timeout error"),
            Err(TestError::InvalidPartitionBound { .. }) => {
                panic!("unexpected partition bound error")
            }
            Err(TestError::InvalidUtf16 { .. }) => panic!("unexpected UTF-16 error"),
            Err(TestError::InvalidUtf8 { .. }) => panic!("unexpected UTF-8 error"),
            Err(TestError::Other(value)) => panic!("unexpected error: {}", value),
            Ok(_) => panic!("expected parse error"),
        }
    }

    #[test]
    fn trims_ascii_whitespace() {
        assert_eq!(trim_ascii(b" \t\r\n42 \n"), b"42");
        assert_eq!(trim_ascii(b" \t "), b"");
    }

    #[test]
    fn compares_ascii_case_insensitively() {
        assert!(eq_ascii_ignore_case(b"TRUE", b"true"));
        assert!(!eq_ascii_ignore_case(b"truth", b"true"));
    }

    #[test]
    fn connection_limiter_blocks_until_a_permit_is_released() {
        let limiter = OdbcConnectionLimiter::new(1);
        let permit = limiter.acquire();
        let limiter_for_thread = Arc::clone(&limiter);
        let (tx, rx) = mpsc::channel();

        let handle = thread::spawn(move || {
            let _permit = limiter_for_thread.acquire();
            tx.send(()).unwrap();
        });

        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(permit);
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn connection_limiter_uses_query_count_default() {
        assert_eq!(connection_limiter(None, 0).unwrap().max_connections(), 1);
        assert_eq!(connection_limiter(None, 3).unwrap().max_connections(), 3);
        assert_eq!(connection_limiter(Some(2), 8).unwrap().max_connections(), 2);
    }

    #[cfg(feature = "dst_arrow")]
    fn test_stream_plan(
        stream_queue_capacity: usize,
        cancelled: Arc<AtomicBool>,
    ) -> OdbcRecordBatchStreamPlan<TestType, TestError> {
        OdbcRecordBatchStreamPlan {
            conn: String::new(),
            queries: Vec::new(),
            cancelled,
            max_str_len: 1024,
            lob_strategy: OdbcLobStrategy::Bounded,
            map_type: Box::new(|_, _, _| Ok(TestType::Text)),
            batch_size: 1,
            connection_limiter: OdbcConnectionLimiter::new(1),
            execution_options: OdbcExecutionOptions::default(),
            pre_execution_queries: Arc::from(Vec::<String>::new().into_boxed_slice()),
            stream_queue_capacity,
            replace_invalid_utf16: false,
            replace_invalid_utf8: false,
            arrow_schema: Arc::new(Schema::empty()),
            _marker: PhantomData,
        }
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn stream_queue_capacity_is_bounded_by_active_connections() {
        assert_eq!(stream_queue_capacity(1, 1), 2);
        assert_eq!(stream_queue_capacity(4, 2), 4);
        assert_eq!(stream_queue_capacity(100, 100), 4);
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn record_batch_iterator_uses_bounded_channel() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let iterator = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            test_stream_plan(1, cancelled),
        );
        let sender = iterator.sender.as_ref().unwrap();
        let schema = Arc::new(Schema::empty());

        sender
            .try_send(Ok(RecordBatch::new_empty(Arc::clone(&schema))))
            .unwrap();
        assert!(matches!(
            sender.try_send(Ok(RecordBatch::new_empty(schema))),
            Err(std::sync::mpsc::TrySendError::Full(_))
        ));
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn dropping_record_batch_iterator_cancels_and_disconnects_sender() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let iterator = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            test_stream_plan(1, Arc::clone(&cancelled)),
        );
        let sender = iterator.sender.as_ref().unwrap().clone();

        drop(iterator);

        assert!(cancelled.load(Ordering::Acquire));
        assert!(sender
            .send(Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))))
            .is_err());
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn producer_error_after_batch_is_not_eof() {
        let mut iter = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            test_stream_plan(2, Arc::new(AtomicBool::new(false))),
        );
        iter.plan.take();
        let sender = iter.sender.take().unwrap();
        sender
            .send(Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))))
            .unwrap();
        sender
            .send(Err(ConnectorXError::Other(anyhow!("injected"))))
            .unwrap();
        drop(sender);
        assert!(iter.next_batch().unwrap().is_ok());
        assert!(iter
            .next_batch()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("injected"));
        assert!(iter.next_batch().is_none());
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn worker_panic_is_reported_once() {
        let mut iter = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            test_stream_plan(1, Arc::new(AtomicBool::new(false))),
        );
        iter.plan.take();
        iter.sender.take();
        iter.worker = Some(thread::spawn(|| panic!("injected")));
        assert!(iter.next_batch().unwrap().is_err());
        assert!(iter.next_batch().is_none());
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn slow_reader_drop_releases_blocked_sender_and_permit() {
        let cancel = Arc::new(AtomicBool::new(false));
        let plan = test_stream_plan(1, cancel.clone());
        let limiter = plan.connection_limiter.clone();
        let iter = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            plan,
        );
        let tx = iter.sender.as_ref().unwrap().clone();
        let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
        tx.send(Ok(empty.clone())).unwrap();
        let permit = limiter.acquire();
        let (done, rx) = std::sync::mpsc::channel();
        let worker = thread::spawn(move || {
            assert!(tx.send(Ok(empty)).is_err());
            drop(permit);
            done.send(()).unwrap();
        });
        drop(iter);
        rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        worker.join().unwrap();
        assert!(cancel.load(Ordering::Acquire));
        assert_eq!(*limiter.lock_active_connections(), 0);
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn empty_stream_worker_is_joined_after_channel_closes() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut iterator = OdbcRecordBatchIterator::<TestType, TestError>::new(
            Vec::new(),
            Arc::new(Schema::empty()),
            test_stream_plan(1, cancelled),
        );

        iterator.prepare();
        assert!(iterator.worker.is_some());
        assert!(iterator.next_batch().transpose().unwrap().is_none());
        assert!(iterator.worker.is_none());
    }

    #[test]
    fn validates_odbc_batch_and_buffer_limits() {
        validate_batch_and_buffer_limits(
            "Odbc",
            "ODBC_BATCH_SIZE",
            16_384,
            "ODBC_MAX_STR_LEN",
            16 * 1024,
        )
        .unwrap();

        let err = validate_batch_and_buffer_limits(
            "Odbc",
            "ODBC_BATCH_SIZE",
            0,
            "ODBC_MAX_STR_LEN",
            1024,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("ODBC_BATCH_SIZE must be at least 1"),
            "{}",
            err
        );

        let err = validate_batch_and_buffer_limits(
            "Odbc",
            "ODBC_BATCH_SIZE",
            MAX_BATCH_SIZE + 1,
            "ODBC_MAX_STR_LEN",
            1024,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("ODBC_BATCH_SIZE"), "{}", err);
        assert!(err.contains(&MAX_BATCH_SIZE.to_string()), "{}", err);

        let err = validate_batch_and_buffer_limits(
            "Odbc",
            "ODBC_BATCH_SIZE",
            1024,
            "ODBC_MAX_STR_LEN",
            MAX_STR_LEN + 1,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("ODBC_MAX_STR_LEN"), "{}", err);
        assert!(err.contains(&MAX_STR_LEN.to_string()), "{}", err);

        let err = validate_batch_and_buffer_limits(
            "Odbc",
            "ODBC_BATCH_SIZE",
            16_384,
            "ODBC_MAX_STR_LEN",
            32 * 1024,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("per variable-width column"), "{}", err);
        assert!(
            err.contains(&MAX_VARIABLE_COLUMN_BUFFER_BYTES.to_string()),
            "{}",
            err
        );
    }

    #[test]
    fn execution_options_map_login_timeout_to_connection_options() {
        let options = OdbcExecutionOptions::new(Some(7), Some(11)).unwrap();

        assert_eq!(options.connection_options().login_timeout_sec, Some(7));
    }

    #[test]
    fn execution_options_reject_zero_timeouts() {
        assert!(OdbcExecutionOptions::new(Some(0), None).is_err());
        assert!(OdbcExecutionOptions::new(None, Some(0)).is_err());
    }

    #[test]
    fn incomplete_prepared_metadata_requests_fallback() {
        let unsupported = || odbc_api::Error::NoDiagnostics {
            function: "unsupported",
        };
        for stage in 0..=5 {
            let cols = probe_columns(
                &mut (),
                |_| {
                    if stage == 0 {
                        Err(unsupported())
                    } else {
                        Ok(())
                    }
                },
                |_| match stage {
                    1 => Err(unsupported()),
                    2 => Ok(0),
                    3 => Ok(-1),
                    _ => Ok(2),
                },
                |_, i| {
                    if stage == 4 && i == 2 {
                        Err(unsupported())
                    } else {
                        Ok(i)
                    }
                },
            )
            .unwrap();
            assert_eq!(cols, (stage == 5).then(|| vec![1, 2]));
        }
        assert!(probe_columns(
            &mut (),
            |_| Err(odbc_api::Error::NoDiagnostics {
                function: "HYT00 timeout"
            }),
            |_| Ok(1),
            |_, i| Ok(i)
        )
        .is_err());
    }

    #[test]
    fn timeout_classifier_matches_odbc_timeout_states_and_text() {
        assert!(is_odbc_timeout_message("HYT00: timeout expired"));
        assert!(is_odbc_timeout_message("HYT01 connection timeout"));
        assert!(is_odbc_timeout_message("Login timed out"));
        assert!(!is_odbc_timeout_message("28000 invalid authorization"));
    }

    #[test]
    fn parses_bool_variants() {
        assert!(parse_bool::<TestError>(b" true ").unwrap());
        assert!(parse_bool::<TestError>(b"1").unwrap());
        assert!(!parse_bool::<TestError>(b"FALSE").unwrap());
        assert!(!parse_bool::<TestError>(b"0").unwrap());

        let (value, ty) = parse_value_error(parse_bool::<TestError>(b"maybe"));
        assert_eq!(value, "maybe");
        assert_eq!(ty, "bool");
    }

    #[test]
    fn parses_i64_with_overflow_detection() {
        assert_eq!(
            parse_i64_with_ty::<TestError>(b" -42 ", "i64").unwrap(),
            -42
        );
        assert_eq!(parse_i64_with_ty::<TestError>(b"+42", "i64").unwrap(), 42);

        let (_, ty) = parse_value_error(parse_i64_with_ty::<TestError>(
            b"9223372036854775808",
            "i64",
        ));
        assert_eq!(ty, "i64");
    }

    #[test]
    fn parses_numeric_and_temporal_values() {
        assert!(parse_time::<TestError>(b"12:34:56.1234561").is_err());
        assert!(parse_timestamp::<TestError>(b"2026-05-07 12:34:56.1234561").is_err());
        assert_eq!(parse_u8::<TestError>(b"255").unwrap(), 255);
        assert_eq!(parse_i16::<TestError>(b"-12").unwrap(), -12);
        assert_eq!(parse_i32::<TestError>(b"1234").unwrap(), 1234);
        assert_eq!(parse_i64::<TestError>(b"-1234").unwrap(), -1234);
        assert_eq!(parse_f32::<TestError>(b"1.5").unwrap(), 1.5);
        assert_eq!(parse_f64::<TestError>(b"1.25").unwrap(), 1.25);
        assert_eq!(
            parse_decimal::<TestError>(b"123.45").unwrap(),
            "123.45".parse::<Decimal>().unwrap()
        );
        assert_eq!(
            parse_date::<TestError>(b"2026-05-07").unwrap(),
            NaiveDate::from_ymd_opt(2026, 5, 7).unwrap()
        );
        assert_eq!(
            parse_time::<TestError>(b"12:34:56.123456").unwrap(),
            NaiveTime::from_hms_micro_opt(12, 34, 56, 123456).unwrap()
        );
        assert_eq!(
            parse_timestamp::<TestError>(b"2026-05-07 12:34:56.123456").unwrap(),
            NaiveDate::from_ymd_opt(2026, 5, 7)
                .unwrap()
                .and_hms_micro_opt(12, 34, 56, 123456)
                .unwrap()
        );
    }

    #[test]
    fn parses_integer_partition_values() {
        assert_eq!(
            parse_partition_value::<TestError>(b"  -42  ", "Odbc", "id", "min").unwrap(),
            -42
        );
        assert_eq!(
            parse_partition_value::<TestError>(b"42", "Odbc", "id", "max").unwrap(),
            42
        );
    }

    #[test]
    fn rejects_empty_partition_values() {
        match parse_partition_value::<TestError>(b"", "Odbc", "id", "min") {
            Err(TestError::InvalidPartitionBound {
                source_name,
                column_name,
                bound_name,
                value,
                reason,
            }) => {
                assert_eq!(source_name, "Odbc");
                assert_eq!(column_name, "id");
                assert_eq!(bound_name, "min");
                assert_eq!(value, "");
                assert_eq!(reason, "partition range query returned an empty value");
            }
            other => panic!("unexpected result: {:?}", other),
        }
    }

    #[test]
    fn rejects_null_partition_bounds() {
        match parse_partition_bound::<TestError>(None, "Db2", "amount", "max") {
            Err(TestError::InvalidPartitionBound {
                source_name,
                column_name,
                bound_name,
                value,
                reason,
            }) => {
                assert_eq!(source_name, "Db2");
                assert_eq!(column_name, "amount");
                assert_eq!(bound_name, "max");
                assert_eq!(value, "NULL");
                assert_eq!(reason, "partition range query returned NULL");
            }
            other => panic!("unexpected result: {:?}", other),
        }
    }

    #[test]
    fn parses_decimal_text_into_exact_decimal128_mantissas() {
        let parse = |text: &[u8], precision, scale| {
            parse_decimal_mantissa::<TestError>(text, precision, scale)
        };

        assert_eq!(parse(b"123.45", 5, 2).unwrap(), 12345);
        assert_eq!(parse(b" -0.000 ", 10, 3).unwrap(), 0);
        assert_eq!(parse(b"+.5", 3, 2).unwrap(), 50);
        assert_eq!(parse(b"7.", 3, 1).unwrap(), 70);
        assert_eq!(parse(b"000042.10", 6, 2).unwrap(), 4210);
        // Extra fraction digits are accepted only when they are zeros.
        assert_eq!(parse(b"1.500000", 5, 2).unwrap(), 150);

        // Beyond rust_decimal's 28 significant digits: DECIMAL(31,6) and (38,x).
        assert_eq!(
            parse(b"1234567890123456789012345.123456", 31, 6).unwrap(),
            1234567890123456789012345123456_i128
        );
        assert_eq!(
            parse(b"-99999999999999999999999999999999999999", 38, 0).unwrap(),
            -99999999999999999999999999999999999999_i128
        );
        assert_eq!(
            parse(b"1234567890123456789012345678.0123456789", 38, 10).unwrap(),
            12345678901234567890123456780123456789_i128
        );
        // 28 / 29 significant digit boundary.
        assert_eq!(
            parse(b"9999999999999999999999999999", 28, 0).unwrap(),
            9999999999999999999999999999_i128
        );
        assert_eq!(
            parse(b"99999999999999999999999999999", 29, 0).unwrap(),
            99999999999999999999999999999_i128
        );
    }

    #[test]
    fn rejects_decimal_text_that_would_need_rounding_or_overflow() {
        let parse = |text: &[u8], precision, scale| {
            parse_decimal_mantissa::<TestError>(text, precision, scale)
        };

        assert!(parse(b"1.235", 5, 2).is_err(), "must not round");
        assert!(parse(b"1000", 5, 2).is_err(), "integer part exceeds p-s");
        assert!(parse(b"999", 5, 2).is_ok());
        assert!(parse(b"", 5, 2).is_err());
        assert!(parse(b"-", 5, 2).is_err());
        assert!(parse(b".", 5, 2).is_err());
        assert!(parse(b"1.2.3", 5, 2).is_err());
        assert!(parse(b"12a", 5, 2).is_err());
        assert!(
            parse(b"1", 39, 0).is_err(),
            "Decimal128 max precision is 38"
        );
        assert!(parse(b"1", 2, 3).is_err(), "scale cannot exceed precision");
    }

    #[test]
    fn decimal_limits_and_metadata() {
        for precision in [28, 29, 31, 38] {
            let n = 10_i128.pow(precision) - 1;
            for value in [n, -n] {
                assert_eq!(
                    parse_decimal_mantissa::<TestError>(
                        value.to_string().as_bytes(),
                        precision as u8,
                        0
                    )
                    .unwrap(),
                    value
                );
            }
        }
        for (p, s) in [(0, 0), (39, 0), (3, -1), (2, 3), (38, 128)] {
            assert!(decimal_metadata(p, s).is_err());
        }
        assert!(parse_decimal::<TestError>(b"1.00000000000000000000000000001").is_err());
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn decimal_arrays_preserve_values_wider_than_rust_decimal() {
        use arrow::array::{Array, Decimal128Array};

        let column = OdbcColumn::Bytes(vec![
            Some(b"1234567890123456789012345.123456".to_vec()),
            Some(b"-0.000001".to_vec()),
            None,
        ]);
        let array = build_decimal_array_from_owned::<TestError>(&column, 3, true, 31, 6).unwrap();
        let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(array.value(0), 1234567890123456789012345123456_i128);
        assert_eq!(array.value(1), -1);
        assert!(array.is_null(2));
        assert_eq!(array.precision(), 31);
        assert_eq!(array.scale(), 6);
    }

    #[test]
    fn rejects_decimal_partition_values_without_truncation() {
        for value in [b"42.9".as_slice(), b"-42.9", b"123.0001", b"123.0"] {
            match parse_partition_value::<TestError>(value, "Sybase", "price", "min") {
                Err(TestError::InvalidPartitionBound {
                    source_name,
                    column_name,
                    bound_name,
                    value,
                    reason,
                }) => {
                    assert_eq!(source_name, "Sybase");
                    assert_eq!(column_name, "price");
                    assert_eq!(bound_name, "min");
                    assert!(value.contains('.') || value.contains('e') || value.contains('E'));
                    assert_eq!(
                        reason,
                        "partition range must be an i64 integer; decimal or fractional bounds are not supported"
                    );
                }
                other => panic!("unexpected result: {:?}", other),
            }
        }
    }

    #[test]
    fn rejects_non_numeric_partition_values() {
        match parse_partition_value::<TestError>(b"not-a-number", "Odbc", "id", "max") {
            Err(TestError::InvalidPartitionBound {
                source_name,
                column_name,
                bound_name,
                value,
                reason,
            }) => {
                assert_eq!(source_name, "Odbc");
                assert_eq!(column_name, "id");
                assert_eq!(bound_name, "max");
                assert_eq!(value, "not-a-number");
                assert_eq!(reason, "partition range value is not a valid i64 integer");
            }
            other => panic!("unexpected result: {:?}", other),
        }
    }

    #[test]
    fn derives_buffer_lengths_from_column_metadata_when_available() {
        assert_eq!(
            TestType::Text.buffer_max_len(
                DataType::Varchar {
                    length: std::num::NonZeroUsize::new(12),
                },
                1024,
            ),
            48
        );
        assert_eq!(
            TestType::Binary.buffer_max_len(
                DataType::Varbinary {
                    length: std::num::NonZeroUsize::new(12),
                },
                1024,
            ),
            12
        );
        assert_eq!(
            TestType::Text.buffer_max_len(
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                1024,
            ),
            12
        );
        assert_eq!(
            TestType::WText.buffer_max_len(
                DataType::WVarchar {
                    length: std::num::NonZeroUsize::new(12),
                },
                1024,
            ),
            12
        );
    }

    #[test]
    fn rejects_overflow_including_one_oversized_row() {
        let names = vec!["a".into(), "b".into()];
        for width in [usize::MAX, MAX_BATCH_BUFFER_BYTES / 2] {
            assert!(
                bounded_batch_size("Test", &[TestType::Text; 2], &[width; 2], &names, 1).is_err()
            );
        }
        assert!(bounded_batch_size("Test", &[TestType::Text], &[], &names, 1).is_err());
        assert_eq!(
            connection_limiter(None, usize::MAX)
                .unwrap()
                .max_connections(),
            8
        );
    }

    #[test]
    fn bounded_batch_size_keeps_small_rows_unchanged() {
        let names = vec!["id".to_string(), "name".to_string()];
        let batch = bounded_batch_size(
            "Test",
            &[TestType::I32, TestType::Text],
            &[0, 1020],
            &names,
            1024,
        )
        .unwrap();
        assert_eq!(batch, 1024);
    }

    #[test]
    fn bounded_batch_size_shrinks_for_wide_driver_reported_columns() {
        // A CLOB(1M)-style column: utf8_len reports 4 MiB per value, which at
        // 1024 rows would reserve 4 GiB for one column.
        let names = vec!["id".to_string(), "doc".to_string()];
        let batch = bounded_batch_size(
            "Test",
            &[TestType::I32, TestType::Text],
            &[0, 4 * 1024 * 1024],
            &names,
            1024,
        )
        .unwrap();
        assert!(batch < 1024);
        assert!(batch >= 1);
        assert!(batch * (4 * 1024 * 1024 + 1) <= MAX_VARIABLE_COLUMN_BUFFER_BYTES);
    }

    #[test]
    fn bounded_batch_size_caps_total_row_buffers() {
        // Many medium-width columns each fit, but together exceed the batch cap.
        let schema = vec![TestType::WText; 64];
        let max_lens = vec![32 * 1024; 64];
        let names: Vec<String> = (0..64).map(|i| format!("c{i}")).collect();
        let batch = bounded_batch_size("Test", &schema, &max_lens, &names, 4096).unwrap();
        let row_bytes: usize = schema
            .iter()
            .zip(&max_lens)
            .map(|(ty, &len)| buffer_desc_row_bytes(ty.buffer_desc(len)))
            .sum();
        assert!(batch < 4096);
        assert!(batch * row_bytes <= MAX_BATCH_BUFFER_BYTES);
    }

    #[test]
    fn bounded_batch_size_rejects_single_values_beyond_the_column_limit() {
        let names = vec!["blob".to_string()];
        let err = bounded_batch_size(
            "Test",
            &[TestType::Binary],
            &[MAX_VARIABLE_COLUMN_BUFFER_BYTES + 1],
            &names,
            1024,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("\"blob\""), "{err}");
        assert!(err.contains("lob_strategy=piecewise"), "{err}");
    }

    #[test]
    fn falls_back_to_default_buffer_length_without_metadata() {
        assert_eq!(
            TestType::Text.buffer_max_len(DataType::LongVarchar { length: None }, 1024),
            1024
        );
        assert_eq!(
            TestType::Binary.buffer_max_len(DataType::LongVarbinary { length: None }, 1024),
            1024
        );
        assert_eq!(
            TestType::I32.buffer_max_len(
                DataType::Varchar {
                    length: std::num::NonZeroUsize::new(12),
                },
                1024,
            ),
            1024
        );
    }

    #[cfg(feature = "dst_arrow")]
    #[test]
    fn piecewise_lob_strategy_only_selects_long_or_unknown_variable_columns() {
        #[cfg(feature = "src_sybase")]
        assert!(uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[crate::sources::sybase::SybaseTypeSystem::Binary(false)],
            &[DataType::LongVarbinary {
                length: NonZeroUsize::new(128)
            }],
            1024,
        ));
        // ASE binds IMAGE through a text buffer for FreeTDS hex.
        assert!(uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[TestType::Text],
            &[DataType::LongVarbinary { length: None }],
            1024,
        ));
        assert!(!uses_piecewise_lobs(
            OdbcLobStrategy::Bounded,
            &[TestType::Text],
            &[DataType::LongVarchar { length: None }],
            4,
        ));
        assert!(uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[TestType::Text],
            &[DataType::LongVarchar { length: None }],
            4,
        ));
        assert!(uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[TestType::Binary],
            &[DataType::LongVarbinary {
                length: std::num::NonZeroUsize::new(128),
            }],
            4,
        ));
        assert!(!uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[TestType::Text],
            &[DataType::Varchar {
                length: std::num::NonZeroUsize::new(128),
            }],
            4,
        ));
        assert!(uses_piecewise_lobs(
            OdbcLobStrategy::Piecewise,
            &[TestType::Binary],
            &[DataType::Other {
                data_type: odbc_api::sys::SqlDataType(-98),
                column_size: None,
                decimal_digits: 0,
            }],
            4,
        ));
    }

    #[test]
    fn truncation_error_reports_required_length_for_real_truncation() {
        let message = truncation_error(
            "Odbc",
            "ODBC_MAX_STR_LEN",
            6,
            Some("long_text"),
            Some(TestType::Text),
            Indicator::Length(2048),
        )
        .to_string();

        assert!(
            message.contains("column \"long_text\" (#7, Text)"),
            "{}",
            message
        );
        assert!(message.contains("2048 bytes required"), "{}", message);
        assert!(message.contains("increase ODBC_MAX_STR_LEN"), "{}", message);
    }

    #[test]
    fn truncation_error_explains_no_total_requires_sized_cast() {
        let message = truncation_error(
            "Sybase",
            "SYBASE_MAX_STR_LEN",
            2,
            Some("payload"),
            Some(TestType::Binary),
            Indicator::NoTotal,
        )
        .to_string();

        assert!(
            message.contains("column \"payload\" (#3, Binary)"),
            "{}",
            message
        );
        assert!(message.contains("NoTotal"), "{}", message);
        assert!(message.contains("may not help"), "{}", message);
        assert!(message.contains("varchar(N)"), "{}", message);
        assert!(message.contains("varbinary(N)"), "{}", message);
    }

    #[test]
    fn truncation_error_falls_back_to_index_when_metadata_is_missing() {
        let message = truncation_error(
            "Odbc",
            "ODBC_MAX_STR_LEN",
            1,
            None,
            None::<TestType>,
            Indicator::Length(256),
        )
        .to_string();

        assert!(message.contains("column 2"), "{}", message);
        assert!(!message.contains("#2"), "{}", message);
    }

    #[test]
    fn formats_cells_as_strings() {
        assert_eq!(
            OdbcValue::Bytes(Cow::Borrowed(b"hello")).to_utf8_string(),
            "hello"
        );
        assert_eq!(OdbcValue::U8(7).to_utf8_string(), "7");
        assert_eq!(
            OdbcValue::Date(Date {
                year: 2026,
                month: 5,
                day: 7,
            })
            .to_utf8_string(),
            "2026-05-07"
        );
        assert_eq!(
            OdbcValue::Time(Time {
                hour: 12,
                minute: 34,
                second: 56,
            })
            .to_utf8_string(),
            "12:34:56"
        );
        assert_eq!(
            OdbcValue::Timestamp(Timestamp {
                year: 2026,
                month: 5,
                day: 7,
                hour: 12,
                minute: 34,
                second: 56,
                fraction: 123456789,
            })
            .to_utf8_string(),
            "2026-05-07 12:34:56.123456789"
        );
    }

    #[test]
    fn columnar_batch_cells_borrow_stored_bytes() {
        let bytes = OdbcColumn::Bytes(vec![Some(b"abc".to_vec()), None]);
        assert_eq!(bytes.bytes(0).unwrap().unwrap(), b"abc");
        assert!(bytes.bytes(1).unwrap().is_none());

        match bytes.cell(0).unwrap() {
            OdbcValue::Bytes(value) => assert!(matches!(value, Cow::Borrowed(b"abc"))),
            value => panic!("unexpected value: {:?}", value),
        }

        let ints = OdbcColumn::NullableI32(vec![Some(42), None]);
        assert_eq!(cell_i32::<TestError>(ints.cell(0).unwrap()).unwrap(), 42);
        assert!(ints.cell(1).is_none());
        assert!(ints.bytes(0).is_none());
    }

    #[test]
    fn byte_column_reuses_existing_slot_capacity() {
        let mut values = Vec::new();
        fill_byte_column(&mut values, 1, |_| Some(b"abcdef"));
        let first_ptr = values[0].as_ref().unwrap().as_ptr();
        let first_capacity = values[0].as_ref().unwrap().capacity();

        fill_byte_column(&mut values, 1, |_| Some(b"abc"));
        let slot = values[0].as_ref().unwrap();
        assert_eq!(slot, b"abc");
        assert_eq!(slot.as_ptr(), first_ptr);
        assert_eq!(slot.capacity(), first_capacity);
    }

    #[test]
    fn invalid_utf16_errors_by_default_with_column_context() {
        let mut bytes = Vec::new();
        let error = decode_utf16_to_utf8::<TestError>(
            &[b'o' as u16, 0xD800, b'k' as u16],
            &mut bytes,
            "Odbc",
            2,
            Some("wide_text"),
            7,
            false,
        )
        .unwrap_err();

        match error {
            TestError::InvalidUtf16 {
                source_name,
                column_name,
                row_index,
                byte_offset,
                surrogate,
            } => {
                assert_eq!(source_name, "Odbc");
                assert_eq!(column_name, "wide_text");
                assert_eq!(row_index, 7);
                assert_eq!(byte_offset, 2);
                assert_eq!(surrogate, 0xD800);
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[test]
    fn invalid_utf16_can_be_replaced_by_explicit_opt_in() {
        let mut bytes = Vec::new();
        decode_utf16_to_utf8::<TestError>(
            &[b'o' as u16, 0xD800, b'k' as u16],
            &mut bytes,
            "Odbc",
            2,
            Some("wide_text"),
            7,
            true,
        )
        .unwrap();

        assert_eq!(String::from_utf8(bytes).unwrap(), "o\u{FFFD}k");
    }

    #[test]
    fn invalid_utf8_errors_by_default_with_column_context() {
        let error =
            decode_utf8_to_string::<TestError>(b"o\xFFk", "Odbc", 2, Some("narrow_text"), 7, false)
                .unwrap_err();

        match error {
            TestError::InvalidUtf8 {
                source_name,
                column_name,
                row_index,
                byte_offset,
            } => {
                assert_eq!(source_name, "Odbc");
                assert_eq!(column_name, "narrow_text");
                assert_eq!(row_index, 7);
                assert_eq!(byte_offset, 1);
            }
            other => panic!("unexpected error: {:?}", other),
        }
    }

    #[test]
    fn invalid_utf8_can_be_replaced_by_explicit_opt_in() {
        let value =
            decode_utf8_to_string::<TestError>(b"o\xFFk", "Odbc", 2, Some("narrow_text"), 7, true)
                .unwrap();

        assert_eq!(value.as_ref(), "o\u{FFFD}k");
    }
}

macro_rules! impl_parse_from_bytes {
    ($parser:ty, $error:ty, $t:ty, $name:literal, $parse:ident) => {
        impl<'r> $crate::sources::Produce<'r, $t> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<$t, $error> {
                let bytes = self.required_bytes::<$t>($name)?;
                $crate::sources::odbc_core::$parse::<$error>(bytes)
            }
        }

        impl<'r> $crate::sources::Produce<'r, Option<$t>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Option<$t>, $error> {
                match self.next_bytes::<$t>()? {
                    Some(bytes) => Ok(Some($crate::sources::odbc_core::$parse::<$error>(bytes)?)),
                    None => Ok(None),
                }
            }
        }
    };
}

macro_rules! impl_parse_from_cell {
    ($parser:ty, $error:ty, $t:ty, $name:literal, $parse:ident) => {
        impl<'r> $crate::sources::Produce<'r, $t> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<$t, $error> {
                let cell = self.required_cell::<$t>($name)?;
                $crate::sources::odbc_core::$parse::<$error>(cell)
            }
        }

        impl<'r> $crate::sources::Produce<'r, Option<$t>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Option<$t>, $error> {
                match self.next_cell() {
                    Some(cell) => Ok(Some($crate::sources::odbc_core::$parse::<$error>(cell)?)),
                    None => Ok(None),
                }
            }
        }
    };
}

macro_rules! impl_bool_produce {
    ($parser:ty, $error:ty) => {
        impl<'r> $crate::sources::Produce<'r, bool> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<bool, $error> {
                $crate::sources::odbc_core::cell_bool::<$error>(self.required_cell::<bool>("bool")?)
            }
        }

        impl<'r> $crate::sources::Produce<'r, Option<bool>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Option<bool>, $error> {
                match self.next_cell() {
                    Some(cell) => Ok(Some($crate::sources::odbc_core::cell_bool::<$error>(cell)?)),
                    None => Ok(None),
                }
            }
        }
    };
}

macro_rules! impl_string_produce {
    ($parser:ty, $error:ty) => {
        impl<'r> $crate::sources::Produce<'r, String> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<String, $error> {
                self.required_string::<String>("String")
            }
        }

        impl<'r> $crate::sources::Produce<'r, Option<String>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Option<String>, $error> {
                self.next_string()
            }
        }
    };
}

#[allow(unused_macros)]
macro_rules! impl_bytes_clone_produce {
    ($parser:ty, $error:ty) => {
        impl<'r> $crate::sources::Produce<'r, Vec<u8>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Vec<u8>, $error> {
                Ok(self.required_bytes::<Vec<u8>>("Vec<u8>")?.to_vec())
            }
        }

        impl<'r> $crate::sources::Produce<'r, Option<Vec<u8>>> for $parser {
            type Error = $error;

            fn produce(&'r mut self) -> Result<Option<Vec<u8>>, $error> {
                Ok(self.next_bytes::<Vec<u8>>()?.map(|bytes| bytes.to_vec()))
            }
        }
    };
}

macro_rules! impl_odbc_source_partition_wrapper {
    ($partition:ident, $type_system:ty, $error:ty) => {
        pub struct $partition {
            inner: $crate::sources::odbc_core::OdbcSourcePartition<$type_system, $error>,
        }

        impl $partition {
            pub(crate) fn new(
                inner: $crate::sources::odbc_core::OdbcSourcePartition<$type_system, $error>,
            ) -> Self {
                Self { inner }
            }
        }

        impl $crate::sources::SourcePartition for $partition {
            type TypeSystem = $type_system;
            type Parser<'a> = $crate::sources::odbc_core::OdbcParser<$type_system, $error>;
            type Error = $error;

            fn result_rows(&mut self) -> Result<(), Self::Error> {
                <$crate::sources::odbc_core::OdbcSourcePartition<
                                    $type_system,
                                    $error,
                                > as $crate::sources::SourcePartition>::result_rows(&mut self.inner)
            }

            fn parser(&mut self) -> Result<Self::Parser<'_>, Self::Error> {
                <$crate::sources::odbc_core::OdbcSourcePartition<
                                    $type_system,
                                    $error,
                                > as $crate::sources::SourcePartition>::parser(&mut self.inner)
            }

            fn nrows(&self) -> usize {
                <$crate::sources::odbc_core::OdbcSourcePartition<
                                    $type_system,
                                    $error,
                                > as $crate::sources::SourcePartition>::nrows(&self.inner)
            }

            fn ncols(&self) -> usize {
                <$crate::sources::odbc_core::OdbcSourcePartition<
                                    $type_system,
                                    $error,
                                > as $crate::sources::SourcePartition>::ncols(&self.inner)
            }
        }
    };
}

macro_rules! impl_odbc_runtime_options {
    ($options:ty) => {
        impl $crate::sources::odbc_core::OdbcRuntimeOptions for $options {
            fn max_connections(&self) -> Option<usize> {
                self.max_connections
            }

            fn login_timeout_secs(&self) -> Option<u32> {
                self.login_timeout_secs
            }

            fn query_timeout_secs(&self) -> Option<usize> {
                self.query_timeout_secs
            }

            fn replace_invalid_utf16(&self) -> bool {
                self.replace_invalid_utf16
            }

            fn replace_invalid_utf8(&self) -> bool {
                self.replace_invalid_utf8
            }
        }
    };
}

pub(crate) use impl_bool_produce;
#[allow(unused_imports)]
pub(crate) use impl_bytes_clone_produce;
pub(crate) use impl_odbc_runtime_options;
pub(crate) use impl_odbc_source_partition_wrapper;
pub(crate) use impl_parse_from_bytes;
pub(crate) use impl_parse_from_cell;
pub(crate) use impl_string_produce;

// ==========================================================================
// Arrow fast-path infrastructure (feature = "dst_arrow")
// ==========================================================================

#[cfg(feature = "dst_arrow")]
use crate::{
    arrow_batch_iter::RecordBatchIterator,
    constants::SECONDS_IN_DAY,
    destinations::arrow::{ArrowDestination, ArrowTypeSystem},
};
#[cfg(feature = "dst_arrow")]
use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
        Int64Builder, LargeBinaryBuilder, LargeStringBuilder, Time64MicrosecondBuilder,
        TimestampMicrosecondBuilder,
    },
    datatypes::{DataType as ArrowDataType, Field, Schema},
    record_batch::RecordBatch,
};
#[cfg(feature = "dst_arrow")]
use odbc_api::sys::NULL_DATA;
#[cfg(feature = "dst_arrow")]
use rayon::prelude::*;
#[cfg(feature = "dst_arrow")]
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{sync_channel, Receiver, SyncSender},
    },
    thread,
};

/// Arrow-specific extension of [`OdbcTypePolicy`].
///
/// Maps each type-system variant to an Arrow schema type and builds an
/// [`ArrayRef`] from an ODBC columnar buffer slice.  Invoke
/// [`impl_odbc_arrow_policy!`] to generate this implementation for any
/// standard ODBC-like type system that carries the canonical variants
/// (TinyInt / SmallInt / Int / BigInt / Real / Double / Numeric / Decimal /
/// Bit / Char / Varchar / Text / Binary / Date / Time / Timestamp).
#[cfg(feature = "dst_arrow")]
pub(crate) trait OdbcArrowPolicy: OdbcTypePolicy {
    fn arrow_type(self) -> ArrowTypeSystem;
    fn arrow_data_type(self) -> ArrowDataType;
    fn build_arrow_array<E: OdbcCoreError>(
        self,
        column: AnySlice<'_>,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf16: bool,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E>;
    fn build_arrow_array_from_owned<E: OdbcCoreError>(
        self,
        column: &OdbcColumn,
        nrows: usize,
        col_index: usize,
        column_name: Option<&str>,
        replace_invalid_utf8: bool,
    ) -> Result<ArrayRef, E>;
}

// --- helper functions used by the generic array builders ------------------

#[cfg(feature = "dst_arrow")]
pub(crate) fn require_nullable<E: OdbcCoreError>(
    nullable: bool,
    ty: &'static str,
) -> Result<(), E> {
    if nullable {
        Ok(())
    } else {
        Err(ConnectorXError::cannot_produce::<Vec<u8>>(Some(format!(
            "Odbc NULL for non-null {ty}"
        )))
        .into())
    }
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn validity_from_indicators<E: OdbcCoreError>(
    indicators: &[isize],
    nullable: bool,
    ty: &'static str,
) -> Result<Vec<bool>, E> {
    indicators
        .iter()
        .map(|&indicator| {
            if indicator == NULL_DATA {
                require_nullable::<E>(nullable, ty)?;
                Ok(false)
            } else {
                Ok(true)
            }
        })
        .collect()
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn naive_date_to_arrow_i32<E: OdbcCoreError>(value: NaiveDate) -> Result<i32, E> {
    value
        .and_hms_opt(0, 0, 0)
        .map(|dt| (dt.and_utc().timestamp() / SECONDS_IN_DAY) as i32)
        .ok_or_else(|| {
            ConnectorXError::cannot_produce::<NaiveDate>(Some(format!(
                "cannot convert NaiveDate {value:?} to Arrow Date32"
            )))
            .into()
        })
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn naive_time_to_micro(value: NaiveTime) -> i64 {
    use chrono::Timelike;
    value.num_seconds_from_midnight() as i64 * 1_000_000 + (value.nanosecond() as i64) / 1000
}

#[cfg(feature = "dst_arrow")]
fn append_decimal_value<E: OdbcCoreError>(
    builder: &mut Decimal128Builder,
    bytes: &[u8],
    precision: u8,
    scale: i8,
) -> Result<(), E> {
    let scale = u8::try_from(scale).map_err(|_| anyhow!("negative ODBC decimal scale"))?;
    builder.append_value(parse_decimal_mantissa::<E>(bytes, precision, scale)?);
    Ok(())
}

// local macro used by the array builder functions below
#[cfg(feature = "dst_arrow")]
macro_rules! append_direct_cell_arrow {
    ($E:ty, $column:expr, $row:expr, $builder:expr, $nullable:expr, $ty:literal, $parse:expr) => {
        match odbc_cell_from_column($column, $row) {
            Some(cell) => $builder.append_value(($parse)(cell)?),
            None => {
                require_nullable::<$E>($nullable, $ty)?;
                $builder.append_null();
            }
        }
    };
}

#[cfg(feature = "dst_arrow")]
macro_rules! append_owned_cell_arrow {
    ($E:ty, $column:expr, $row:expr, $builder:expr, $nullable:expr, $ty:literal, $parse:expr) => {
        match $column.cell($row) {
            Some(cell) => $builder.append_value(($parse)(cell)?),
            None => {
                require_nullable::<$E>($nullable, $ty)?;
                $builder.append_null();
            }
        }
    };
}

// --- generic array builder functions --------------------------------------

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_int64_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Int64Builder::with_capacity(nrows);
    match column {
        AnySlice::I8(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I16(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I32(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::I64(values) => builder.append_slice(&values[..nrows]),
        AnySlice::U8(values) => {
            for &v in &values[..nrows] {
                builder.append_value(i64::from(v));
            }
        }
        AnySlice::NullableI8(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI16(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI32(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableI64(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "i64")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        AnySlice::NullableU8(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(i64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "i64")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                append_direct_cell_arrow!(
                    E,
                    other,
                    row_index,
                    builder,
                    nullable,
                    "i64",
                    cell_i64::<E>
                );
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_float32_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float32Builder::with_capacity(nrows);
    match column {
        AnySlice::F32(values) => builder.append_slice(&values[..nrows]),
        AnySlice::NullableF32(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "f32")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        other => {
            for row_index in 0..nrows {
                append_direct_cell_arrow!(
                    E,
                    other,
                    row_index,
                    builder,
                    nullable,
                    "f32",
                    cell_f32::<E>
                );
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_float64_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float64Builder::with_capacity(nrows);
    match column {
        AnySlice::F32(values) => {
            for &v in &values[..nrows] {
                builder.append_value(f64::from(v));
            }
        }
        AnySlice::F64(values) => builder.append_slice(&values[..nrows]),
        AnySlice::NullableF32(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(f64::from(v)),
                    None => {
                        require_nullable::<E>(nullable, "f64")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::NullableF64(values) => {
            let (vals, indicators) = values.raw_values();
            let validity = validity_from_indicators::<E>(&indicators[..nrows], nullable, "f64")?;
            builder.append_values(&vals[..nrows], &validity);
        }
        other => {
            for row_index in 0..nrows {
                append_direct_cell_arrow!(
                    E,
                    other,
                    row_index,
                    builder,
                    nullable,
                    "f64",
                    cell_f64::<E>
                );
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_decimal_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
    precision: u8,
    scale: i8,
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    replace_invalid_utf16: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Decimal128Builder::with_capacity(nrows)
        .with_data_type(ArrowDataType::Decimal128(precision, scale));
    match column {
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => {
                        append_decimal_value::<E>(&mut builder, bytes, precision, scale)?
                    }
                    None => {
                        require_nullable::<E>(nullable, "Decimal")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::WText(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(chars) => {
                        let s = decode_utf16_to_string::<E>(
                            chars,
                            source_name,
                            col_index,
                            column_name,
                            row_index,
                            replace_invalid_utf16,
                        )?;
                        append_decimal_value::<E>(&mut builder, s.as_bytes(), precision, scale)?;
                    }
                    None => {
                        require_nullable::<E>(nullable, "Decimal")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => match &cell {
                        OdbcValue::Bytes(bytes) => append_decimal_value::<E>(
                            &mut builder,
                            bytes.as_ref(),
                            precision,
                            scale,
                        )?,
                        _ => return Err(anyhow!("expected exact decimal text").into()),
                    },
                    None => {
                        require_nullable::<E>(nullable, "Decimal")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_bool_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = BooleanBuilder::with_capacity(nrows);
    match column {
        AnySlice::Bit(values) => {
            for &v in &values[..nrows] {
                builder.append_value(bit_to_bool(v));
            }
        }
        AnySlice::NullableBit(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(bit_to_bool(v)),
                    None => {
                        require_nullable::<E>(nullable, "bool")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                append_direct_cell_arrow!(
                    E,
                    other,
                    row_index,
                    builder,
                    nullable,
                    "bool",
                    cell_bool::<E>
                );
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_string_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeStringBuilder::with_capacity(nrows, nrows * 8);
    match column {
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => builder.append_value(decode_utf8_to_string::<E>(
                        bytes,
                        source_name,
                        col_index,
                        column_name,
                        row_index,
                        replace_invalid_utf8,
                    )?),
                    None => {
                        require_nullable::<E>(nullable, "String")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::WText(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(chars) => builder.append_value(decode_utf16_to_string::<E>(
                        chars,
                        source_name,
                        col_index,
                        column_name,
                        row_index,
                        replace_invalid_utf16,
                    )?),
                    None => {
                        require_nullable::<E>(nullable, "String")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => builder.append_value(cell.to_utf8_string()),
                    None => {
                        require_nullable::<E>(nullable, "String")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
#[allow(dead_code)]
pub(crate) fn build_binary_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeBinaryBuilder::with_capacity(nrows, nrows * 8);
    match column {
        AnySlice::Binary(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => builder.append_value(bytes),
                    None => {
                        require_nullable::<E>(nullable, "Vec<u8>")?;
                        builder.append_null();
                    }
                }
            }
        }
        AnySlice::Text(view) => {
            for row_index in 0..nrows {
                match view.get(row_index) {
                    Some(bytes) => builder.append_value(bytes),
                    None => {
                        require_nullable::<E>(nullable, "Vec<u8>")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => builder.append_value(cell.try_bytes().ok_or_else(|| {
                        ConnectorXError::cannot_produce::<Vec<u8>>(Some(
                            "Odbc typed value for byte-only Vec<u8>".to_string(),
                        ))
                    })?),
                    None => {
                        require_nullable::<E>(nullable, "Vec<u8>")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_date32_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Date32Builder::with_capacity(nrows);
    match column {
        AnySlice::Date(values) => {
            for &v in &values[..nrows] {
                builder.append_value(naive_date_to_arrow_i32::<E>(odbc_date_to_naive::<E>(v)?)?);
            }
        }
        AnySlice::NullableDate(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder
                        .append_value(naive_date_to_arrow_i32::<E>(odbc_date_to_naive::<E>(v)?)?),
                    None => {
                        require_nullable::<E>(nullable, "NaiveDate")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => {
                        builder.append_value(naive_date_to_arrow_i32::<E>(cell_date::<E>(cell)?)?)
                    }
                    None => {
                        require_nullable::<E>(nullable, "NaiveDate")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_time64_micro_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Time64MicrosecondBuilder::with_capacity(nrows);
    match column {
        AnySlice::Time(values) => {
            for &v in &values[..nrows] {
                builder.append_value(naive_time_to_micro(odbc_time_to_naive::<E>(v)?));
            }
        }
        AnySlice::NullableTime(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => {
                        builder.append_value(naive_time_to_micro(odbc_time_to_naive::<E>(v)?))
                    }
                    None => {
                        require_nullable::<E>(nullable, "NaiveTime")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => builder.append_value(naive_time_to_micro(cell_time::<E>(cell)?)),
                    None => {
                        require_nullable::<E>(nullable, "NaiveTime")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_timestamp_micro_array<E: OdbcCoreError>(
    column: AnySlice<'_>,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = TimestampMicrosecondBuilder::with_capacity(nrows);
    match column {
        AnySlice::Timestamp(values) => {
            for &v in &values[..nrows] {
                builder.append_value(
                    odbc_timestamp_to_naive::<E>(v)?
                        .and_utc()
                        .timestamp_micros(),
                );
            }
        }
        AnySlice::NullableTimestamp(values) => {
            for value in values.take(nrows) {
                match value {
                    Some(&v) => builder.append_value(
                        odbc_timestamp_to_naive::<E>(v)?
                            .and_utc()
                            .timestamp_micros(),
                    ),
                    None => {
                        require_nullable::<E>(nullable, "NaiveDateTime")?;
                        builder.append_null();
                    }
                }
            }
        }
        other => {
            for row_index in 0..nrows {
                match odbc_cell_from_column(other, row_index) {
                    Some(cell) => builder
                        .append_value(cell_timestamp::<E>(cell)?.and_utc().timestamp_micros()),
                    None => {
                        require_nullable::<E>(nullable, "NaiveDateTime")?;
                        builder.append_null();
                    }
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_int64_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Int64Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "i64",
            cell_i64::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_float32_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float32Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "f32",
            cell_f32::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_float64_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Float64Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "f64",
            cell_f64::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_decimal_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
    precision: u8,
    scale: i8,
) -> Result<ArrayRef, E> {
    let mut builder = Decimal128Builder::with_capacity(nrows)
        .with_data_type(ArrowDataType::Decimal128(precision, scale));
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(OdbcValue::Bytes(bytes)) => {
                append_decimal_value::<E>(&mut builder, bytes.as_ref(), precision, scale)?
            }
            Some(_) => return Err(anyhow!("expected exact decimal text").into()),
            None => {
                require_nullable::<E>(nullable, "Decimal")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_bool_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = BooleanBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        append_owned_cell_arrow!(
            E,
            column,
            row_index,
            builder,
            nullable,
            "bool",
            cell_bool::<E>
        );
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_string_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
    source_name: &'static str,
    col_index: usize,
    column_name: Option<&str>,
    replace_invalid_utf8: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeStringBuilder::with_capacity(nrows, nrows * 8);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(OdbcValue::Bytes(bytes)) => builder.append_value(decode_utf8_to_string::<E>(
                bytes.as_ref(),
                source_name,
                col_index,
                column_name,
                row_index,
                replace_invalid_utf8,
            )?),
            Some(cell) => builder.append_value(cell.to_utf8_string()),
            None => {
                require_nullable::<E>(nullable, "String")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_binary_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = LargeBinaryBuilder::with_capacity(nrows, nrows * 8);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => builder.append_value(cell.try_bytes().ok_or_else(|| {
                ConnectorXError::cannot_produce::<Vec<u8>>(Some(
                    "ODBC typed value for byte-only Vec<u8>".to_string(),
                ))
            })?),
            None => {
                require_nullable::<E>(nullable, "Vec<u8>")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_date32_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Date32Builder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => {
                builder.append_value(naive_date_to_arrow_i32::<E>(cell_date::<E>(cell)?)?)
            }
            None => {
                require_nullable::<E>(nullable, "NaiveDate")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_time64_micro_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = Time64MicrosecondBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => builder.append_value(naive_time_to_micro(cell_time::<E>(cell)?)),
            None => {
                require_nullable::<E>(nullable, "NaiveTime")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn build_timestamp_micro_array_from_owned<E: OdbcCoreError>(
    column: &OdbcColumn,
    nrows: usize,
    nullable: bool,
) -> Result<ArrayRef, E> {
    let mut builder = TimestampMicrosecondBuilder::with_capacity(nrows);
    for row_index in 0..nrows {
        match column.cell(row_index) {
            Some(cell) => {
                builder.append_value(cell_timestamp::<E>(cell)?.and_utc().timestamp_micros())
            }
            None => {
                require_nullable::<E>(nullable, "NaiveDateTime")?;
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

// --- impl_odbc_arrow_policy! macro ----------------------------------------

/// Generate an [`OdbcArrowPolicy`] implementation for a standard ODBC-like
/// type system.
///
/// The default mode expects the type system to expose the canonical variants:
/// `TinyInt`, `SmallInt`, `Int`, `BigInt`, `Real`, `Double`, `Numeric`,
/// `Decimal`, `Bit`, `Char`, `Varchar`, `Text`, `Binary`, `Date`, `Time`,
/// `Timestamp` — each carrying a single `bool` nullable flag, except
/// `Numeric` and `Decimal`, which carry `(nullable, precision, scale)`.
///
/// The `wide_text` mode additionally expects `WChar`, `WVarchar`, and `WText`
/// variants carrying the same nullable flag. Those variants map to Arrow
/// strings and should be paired with `BufferDesc::WText` in the source's
/// [`OdbcTypePolicy`] implementation.
#[allow(unused_macros)]
macro_rules! impl_odbc_arrow_policy {
    ($TS:ty) => {
        $crate::sources::odbc_core::impl_odbc_arrow_policy!(
            @impl $TS,
            text_variants = [Self::Char(..) | Self::Varchar(..) | Self::Text(..)]
        );
    };
    ($TS:ty, wide_text) => {
        $crate::sources::odbc_core::impl_odbc_arrow_policy!(
            @impl $TS,
            text_variants = [
                Self::Char(..) | Self::Varchar(..) | Self::Text(..) |
                Self::WChar(..) | Self::WVarchar(..) | Self::WText(..)
            ]
        );
    };
    (@impl $TS:ty, text_variants = [$($text_variant:pat_param)|+]) => {
        #[cfg(feature = "dst_arrow")]
        impl $crate::sources::odbc_core::OdbcArrowPolicy for $TS {
            fn arrow_type(self) -> $crate::destinations::arrow::ArrowTypeSystem {
                use $crate::destinations::arrow::ArrowTypeSystem;
                let nullable = $crate::sources::odbc_core::OdbcTypePolicy::nullable(self);
                match self {
                    Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                        ArrowTypeSystem::Int64(nullable)
                    }
                    Self::Real(..) => ArrowTypeSystem::Float32(nullable),
                    Self::Double(..) => ArrowTypeSystem::Float64(nullable),
                    Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                        ArrowTypeSystem::Decimal128(nullable, precision, scale)
                    }
                    Self::Bit(..) => ArrowTypeSystem::Boolean(nullable),
                    $($text_variant)|+ => ArrowTypeSystem::LargeUtf8(nullable),
                    Self::Binary(..) => ArrowTypeSystem::LargeBinary(nullable),
                    Self::Date(..) => ArrowTypeSystem::Date32(nullable),
                    Self::Time(..) => ArrowTypeSystem::Time64Micro(nullable),
                    Self::Timestamp(..) => ArrowTypeSystem::Date64Micro(nullable),
                }
            }

            fn arrow_data_type(self) -> ::arrow::datatypes::DataType {
                use ::arrow::datatypes::{DataType as ArrowDataType, TimeUnit};
                match self {
                    Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                        ArrowDataType::Int64
                    }
                    Self::Real(..) => ArrowDataType::Float32,
                    Self::Double(..) => ArrowDataType::Float64,
                    Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                        ArrowDataType::Decimal128(precision, scale)
                    }
                    Self::Bit(..) => ArrowDataType::Boolean,
                    $($text_variant)|+ => ArrowDataType::LargeUtf8,
                    Self::Binary(..) => ArrowDataType::LargeBinary,
                    Self::Date(..) => ArrowDataType::Date32,
                    Self::Time(..) => ArrowDataType::Time64(TimeUnit::Microsecond),
                    Self::Timestamp(..) => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                }
            }

            fn build_arrow_array<E: $crate::sources::odbc_core::OdbcCoreError>(
                self,
                column: ::odbc_api::buffers::AnySlice<'_>,
                nrows: usize,
                col_index: usize,
                column_name: Option<&str>,
                replace_invalid_utf16: bool,
                replace_invalid_utf8: bool,
            ) -> Result<::std::sync::Arc<dyn ::arrow::array::Array>, E> {
                use $crate::sources::odbc_core::{
                    build_binary_array, build_bool_array, build_date32_array, build_decimal_array,
                    build_float32_array, build_float64_array, build_int64_array,
                    build_string_array, build_time64_micro_array, build_timestamp_micro_array,
                };
                let nullable = $crate::sources::odbc_core::OdbcTypePolicy::nullable(self);
                let source_name =
                    <Self as $crate::sources::odbc_core::OdbcTypePolicy>::source_name();
                match self {
                    Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                        build_int64_array(column, nrows, nullable)
                    }
                    Self::Real(..) => build_float32_array(column, nrows, nullable),
                    Self::Double(..) => build_float64_array(column, nrows, nullable),
                    Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                        build_decimal_array(
                            column,
                            nrows,
                            nullable,
                            precision,
                            scale,
                            source_name,
                            col_index,
                            column_name,
                            replace_invalid_utf16,
                        )
                    }
                    Self::Bit(..) => build_bool_array(column, nrows, nullable),
                    $($text_variant)|+ => build_string_array(
                        column,
                        nrows,
                        nullable,
                        source_name,
                        col_index,
                        column_name,
                        replace_invalid_utf16,
                        replace_invalid_utf8,
                    ),
                    Self::Binary(..) => build_binary_array(column, nrows, nullable),
                    Self::Date(..) => build_date32_array(column, nrows, nullable),
                    Self::Time(..) => build_time64_micro_array(column, nrows, nullable),
                    Self::Timestamp(..) => build_timestamp_micro_array(column, nrows, nullable),
                }
            }

            fn build_arrow_array_from_owned<E: $crate::sources::odbc_core::OdbcCoreError>(
                self,
                column: &$crate::sources::odbc_core::OdbcColumn,
                nrows: usize,
                col_index: usize,
                column_name: Option<&str>,
                replace_invalid_utf8: bool,
            ) -> Result<::std::sync::Arc<dyn ::arrow::array::Array>, E> {
                use $crate::sources::odbc_core::{
                    build_binary_array_from_owned, build_bool_array_from_owned,
                    build_date32_array_from_owned, build_decimal_array_from_owned,
                    build_float32_array_from_owned, build_float64_array_from_owned,
                    build_int64_array_from_owned, build_string_array_from_owned,
                    build_time64_micro_array_from_owned, build_timestamp_micro_array_from_owned,
                };
                let nullable = $crate::sources::odbc_core::OdbcTypePolicy::nullable(self);
                let source_name =
                    <Self as $crate::sources::odbc_core::OdbcTypePolicy>::source_name();
                match self {
                    Self::TinyInt(..) | Self::SmallInt(..) | Self::Int(..) | Self::BigInt(..) => {
                        build_int64_array_from_owned(column, nrows, nullable)
                    }
                    Self::Real(..) => build_float32_array_from_owned(column, nrows, nullable),
                    Self::Double(..) => build_float64_array_from_owned(column, nrows, nullable),
                    Self::Numeric(_, precision, scale) | Self::Decimal(_, precision, scale) => {
                        build_decimal_array_from_owned(column, nrows, nullable, precision, scale)
                    }
                    Self::Bit(..) => build_bool_array_from_owned(column, nrows, nullable),
                    $($text_variant)|+ => {
                        build_string_array_from_owned(
                            column,
                            nrows,
                            nullable,
                            source_name,
                            col_index,
                            column_name,
                            replace_invalid_utf8,
                        )
                    }
                    Self::Binary(..) => build_binary_array_from_owned(column, nrows, nullable),
                    Self::Date(..) => build_date32_array_from_owned(column, nrows, nullable),
                    Self::Time(..) => build_time64_micro_array_from_owned(column, nrows, nullable),
                    Self::Timestamp(..) => {
                        build_timestamp_micro_array_from_owned(column, nrows, nullable)
                    }
                }
            }
        }
    };
}
#[allow(unused_imports)]
pub(crate) use impl_odbc_arrow_policy;

// --- generic Arrow extraction implementation ------------------------------

/// Fetch all `queries` from `conn` and return an [`ArrowDestination`]
/// containing the resulting record batches.
///
/// This is the shared implementation used by `odbc_get_arrow`,
/// `db2_get_arrow`, and `sybase_get_arrow`.  Callers supply the
/// already-resolved ODBC connection string, per-source options, and a
/// `map_type` closure that converts ODBC column metadata to the caller's
/// type system.
#[cfg(feature = "dst_arrow")]
pub(crate) fn odbc_get_arrow_impl<TS, E>(
    conn: &str,
    _origin_query: Option<String>,
    queries: &[CXQuery<String>],
    max_str_len: usize,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
    lob_strategy: OdbcLobStrategy,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    map_type: impl Fn(DataType, Nullability, &str) -> Result<TS, E> + Send + Sync,
) -> Result<ArrowDestination, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync + 'static,
    E: OdbcCoreError + Send + 'static,
{
    let first_query = queries.first().ok_or_else(|| {
        ConnectorXError::Other(anyhow!("ODBC Arrow stream requires at least one query"))
    })?;

    if queries.len() == 1 {
        return odbc_get_arrow_single_query_impl::<TS, E>(
            conn,
            first_query.as_ref(),
            max_str_len,
            batch_size,
            connection_limiter,
            execution_options,
            pre_execution_queries,
            lob_strategy,
            replace_invalid_utf16,
            replace_invalid_utf8,
            map_type,
        );
    }

    let metadata = fetch_metadata_with_data_types::<TS, E, _>(
        TS::source_name(),
        conn,
        first_query.as_ref(),
        max_str_len,
        &connection_limiter,
        execution_options,
        pre_execution_queries,
        &map_type,
    )?;
    let (arrow_types, record_schema) = odbc_arrow_schema(&metadata.names, &metadata.schema);

    let mut destination = ArrowDestination::new();
    destination.allocate_with_schema(
        metadata.names.clone(),
        arrow_types,
        Arc::clone(&record_schema),
    );

    queries.par_iter().try_for_each(|query| {
        fetch_arrow_partition::<TS, E, _, _>(
            conn,
            query.as_str(),
            max_str_len,
            lob_strategy,
            &map_type,
            batch_size,
            Arc::clone(&connection_limiter),
            execution_options,
            pre_execution_queries,
            replace_invalid_utf16,
            replace_invalid_utf8,
            Arc::clone(&record_schema),
            |batch| {
                destination
                    .push_record_batch(batch)
                    .map_err(anyhow::Error::from)?;
                Ok(true)
            },
            || false,
        )
    })?;

    destination
        .finish_odbc_batches()
        .map_err(anyhow::Error::from)?;
    Ok(destination)
}

#[cfg(feature = "dst_arrow")]
fn odbc_get_arrow_single_query_impl<TS, E>(
    conn: &str,
    query: &str,
    max_str_len: usize,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
    lob_strategy: OdbcLobStrategy,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    map_type: impl Fn(DataType, Nullability, &str) -> Result<TS, E> + Send + Sync,
) -> Result<ArrowDestination, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync + 'static,
    E: OdbcCoreError + Send + 'static,
{
    let _connection_permit = connection_limiter.acquire();
    let mut cursor = execute_query_with_pre_execution::<E>(
        TS::source_name(),
        conn,
        query,
        execution_options,
        pre_execution_queries,
    )?;
    let metadata = fetch_metadata_from_cursor::<TS, E, _>(&mut cursor, max_str_len, map_type)?;
    let use_piecewise_lobs = uses_piecewise_lobs(
        lob_strategy,
        &metadata.schema,
        &metadata.data_types,
        max_str_len,
    );

    let (arrow_types, record_schema) = odbc_arrow_schema(&metadata.names, &metadata.schema);

    let mut destination = ArrowDestination::new();
    destination.allocate_with_schema(
        metadata.names.clone(),
        arrow_types,
        Arc::clone(&record_schema),
    );

    if use_piecewise_lobs {
        piecewise_fetch_cursor::<TS, E, _, _>(
            cursor,
            &metadata.names,
            &metadata.schema,
            batch_size,
            replace_invalid_utf16,
            replace_invalid_utf8,
            record_schema,
            |record_batch| {
                destination
                    .push_record_batch(record_batch)
                    .map_err(anyhow::Error::from)?;
                Ok(true)
            },
            || false,
        )?;
    } else {
        arrow_fetch_cursor_to_destination::<TS, E>(
            cursor,
            &metadata.names,
            &metadata.schema,
            &metadata.column_buffer_max_lens,
            batch_size,
            replace_invalid_utf16,
            replace_invalid_utf8,
            record_schema,
            &destination,
        )?;
    }

    destination
        .finish_odbc_batches()
        .map_err(anyhow::Error::from)?;
    Ok(destination)
}

#[cfg(feature = "dst_arrow")]
fn odbc_arrow_schema<TS>(names: &[String], schema: &[TS]) -> (Vec<ArrowTypeSystem>, Arc<Schema>)
where
    TS: OdbcTypePolicy + OdbcArrowPolicy,
{
    let arrow_types = schema.iter().map(|&ty| ty.arrow_type()).collect();
    let fields = names
        .iter()
        .zip(schema)
        .map(|(name, &ty)| Field::new(name, ty.arrow_data_type(), ty.nullable()))
        .collect::<Vec<_>>();
    (arrow_types, Arc::new(Schema::new(fields)))
}

#[cfg(feature = "dst_arrow")]
fn build_record_batch<TS, E>(
    batch: &ColumnarAnyBuffer,
    names: &[String],
    schema: &[TS],
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
) -> Result<RecordBatch, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
{
    let mut columns = Vec::with_capacity(batch.num_cols());
    for col_index in 0..batch.num_cols() {
        let column = batch.column(col_index);
        ensure_column_not_truncated::<E>(
            &column,
            TS::source_name(),
            TS::max_str_len_env(),
            col_index,
            names.get(col_index).map(String::as_str),
            schema.get(col_index).copied(),
        )?;
        columns.push(schema[col_index].build_arrow_array::<E>(
            column,
            batch.num_rows(),
            col_index,
            names.get(col_index).map(String::as_str),
            replace_invalid_utf16,
            replace_invalid_utf8,
        )?);
    }
    Ok(RecordBatch::try_new(arrow_schema, columns).map_err(anyhow::Error::from)?)
}

#[cfg(feature = "dst_arrow")]
fn uses_piecewise_lobs<TS>(
    lob_strategy: OdbcLobStrategy,
    schema: &[TS],
    data_types: &[DataType],
    max_str_len: usize,
) -> bool
where
    TS: OdbcTypePolicy,
{
    lob_strategy == OdbcLobStrategy::Piecewise
        && schema
            .iter()
            .zip(data_types)
            .any(|(&ty, &data_type)| is_piecewise_lob_candidate(ty, data_type, max_str_len))
}

#[cfg(feature = "dst_arrow")]
fn is_piecewise_lob_candidate<TS>(ty: TS, data_type: DataType, max_str_len: usize) -> bool
where
    TS: OdbcTypePolicy,
{
    // FreeTDS exposes IMAGE as binary metadata but returns hex via SQL_C_CHAR.
    // Select SQLGetData by the reported type before considering the binding.
    if matches!(data_type, DataType::LongVarbinary { .. }) {
        return true;
    }
    match ty.buffer_desc(max_str_len) {
        BufferDesc::Text { .. }
            if matches!(
                data_type,
                DataType::Varbinary { .. } | DataType::Binary { .. }
            ) =>
        {
            optional_len_exceeds(data_type.column_size(), 2, max_str_len)
        }
        BufferDesc::Text { .. } => text_lob_exceeds_bound(data_type, max_str_len),
        BufferDesc::WText { .. } => wide_text_lob_exceeds_bound(data_type, max_str_len),
        BufferDesc::Binary { .. } => binary_lob_exceeds_bound(data_type, max_str_len),
        _ => false,
    }
}

#[cfg(feature = "dst_arrow")]
fn text_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarchar { length } | DataType::WLongVarchar { length } => {
            optional_len_exceeds(length, 4, max_str_len)
        }
        DataType::Varchar { length } | DataType::WVarchar { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 4, max_str_len),
        _ => false,
    }
}

#[cfg(feature = "dst_arrow")]
fn wide_text_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarchar { length } | DataType::WLongVarchar { length } => {
            optional_len_exceeds(length, 2, max_str_len)
        }
        DataType::Varchar { length } | DataType::WVarchar { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 2, max_str_len),
        _ => false,
    }
}

#[cfg(feature = "dst_arrow")]
fn binary_lob_exceeds_bound(data_type: DataType, max_str_len: usize) -> bool {
    match data_type {
        DataType::LongVarbinary { length } => optional_len_exceeds(length, 1, max_str_len),
        DataType::Binary { length } | DataType::Varbinary { length } => length.is_none(),
        DataType::Other { column_size, .. } => optional_len_exceeds(column_size, 1, max_str_len),
        _ => false,
    }
}

#[cfg(feature = "dst_arrow")]
fn optional_len_exceeds(
    length: Option<std::num::NonZeroUsize>,
    multiplier: usize,
    max_str_len: usize,
) -> bool {
    length
        .map(|length| length.get().saturating_mul(multiplier) > max_str_len)
        .unwrap_or(true)
}

#[cfg(feature = "dst_arrow")]
fn empty_owned_columns(ncols: usize) -> Vec<OdbcColumn> {
    (0..ncols).map(|_| OdbcColumn::Unsupported).collect()
}

#[cfg(feature = "dst_arrow")]
fn read_chunked<K: odbc_api::parameter::VarKind>(
    row: &mut CursorRow<'_>,
    number: u16,
    out: &mut Vec<K::Element>,
    limit: usize,
    cancelled: &impl Fn() -> bool,
) -> anyhow::Result<bool> {
    use odbc_api::parameter::VarCell;
    let width = std::mem::size_of::<K::Element>();
    let mut chunk = [K::ZERO; 4096];
    let mut expected = None;
    loop {
        if cancelled() {
            return Err(anyhow!("ODBC read cancelled"));
        }
        chunk[4095] = K::ZERO;
        let mut cell = VarCell::<_, K>::from_buffer(&mut chunk[..], Indicator::NoTotal);
        row.get_data(number, &mut cell)?;
        match cell.indicator() {
            Indicator::Null if out.is_empty() => return Ok(false),
            Indicator::Null | Indicator::NoTotal => {
                return Err(anyhow!("ambiguous SQLGetData length"))
            }
            Indicator::Length(bytes) => {
                if expected.is_some_and(|n| n != bytes)
                    || bytes % width != 0
                    || bytes > limit.saturating_sub(std::mem::size_of_val(out.as_slice()))
                {
                    return Err(anyhow!(
                        "invalid SQLGetData length or piecewise batch limit exceeded"
                    ));
                }
                let part = cell
                    .as_slice()
                    .ok_or_else(|| anyhow!("missing SQLGetData value"))?;
                let consumed = std::mem::size_of_val(part);
                expected = bytes.checked_sub(consumed);
                if expected.is_none() || cell.is_complete() != (expected == Some(0)) {
                    return Err(anyhow!("inconsistent SQLGetData length"));
                }
                out.try_reserve_exact(bytes / width)?;
                out.extend_from_slice(part);
                if cell.is_complete() {
                    return Ok(true);
                }
                if part.is_empty() {
                    return Err(anyhow!("SQLGetData made no progress"));
                }
            }
        }
    }
}

#[cfg(feature = "dst_arrow")]
fn fetch_piecewise_cell<TS, E>(
    remaining: usize,
    cancelled: &impl Fn() -> bool,
    row: &mut CursorRow<'_>,
    column: &mut OdbcColumn,
    ty: TS,
    col_index: usize,
    column_name: Option<&str>,
    row_index: usize,
    replace_invalid_utf16: bool,
) -> Result<(), E>
where
    TS: OdbcTypePolicy,
    E: OdbcCoreError,
{
    let column_number = u16::try_from(col_index + 1).map_err(|_| {
        anyhow!(
            "ODBC column index {} exceeds SQLGetData limit",
            col_index + 1
        )
    })?;
    match ty.buffer_desc(1) {
        BufferDesc::Text { .. } => {
            let mut value = Vec::new();
            push_piecewise_bytes::<E>(
                column,
                read_chunked::<odbc_api::parameter::Text>(
                    row,
                    column_number,
                    &mut value,
                    remaining,
                    cancelled,
                )?,
                value,
                TS::source_name(),
                TS::max_str_len_env(),
                col_index,
                column_name,
            )
        }
        BufferDesc::WText { .. } => {
            let mut chars = Vec::new();
            if read_chunked::<odbc_api::parameter::WideText>(
                row,
                column_number,
                &mut chars,
                remaining / 3 * 2,
                cancelled,
            )? {
                let mut bytes = Vec::with_capacity(chars.len() * 3);
                decode_utf16_to_utf8::<E>(
                    &chars,
                    &mut bytes,
                    TS::source_name(),
                    col_index,
                    column_name,
                    row_index,
                    replace_invalid_utf16,
                )?;
                push_piecewise_bytes::<E>(
                    column,
                    true,
                    bytes,
                    TS::source_name(),
                    TS::max_str_len_env(),
                    col_index,
                    column_name,
                )
            } else {
                push_piecewise_bytes::<E>(
                    column,
                    false,
                    Vec::new(),
                    TS::source_name(),
                    TS::max_str_len_env(),
                    col_index,
                    column_name,
                )
            }
        }
        BufferDesc::Binary { .. } => {
            let mut value = Vec::new();
            push_piecewise_bytes::<E>(
                column,
                read_chunked::<odbc_api::parameter::Binary>(
                    row,
                    column_number,
                    &mut value,
                    remaining,
                    cancelled,
                )?,
                value,
                TS::source_name(),
                TS::max_str_len_env(),
                col_index,
                column_name,
            )
        }
        BufferDesc::U8 { .. } => {
            let mut value = Nullable::<u8>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_u8().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I8 { .. } => {
            let mut value = Nullable::<i8>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i8().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I16 { .. } => {
            let mut value = Nullable::<i16>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i16().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I32 { .. } => {
            let mut value = Nullable::<i32>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i32().push(value.into_opt());
            Ok(())
        }
        BufferDesc::I64 { .. } => {
            let mut value = Nullable::<i64>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_i64().push(value.into_opt());
            Ok(())
        }
        BufferDesc::F32 { .. } => {
            let mut value = Nullable::<f32>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_f32().push(value.into_opt());
            Ok(())
        }
        BufferDesc::F64 { .. } => {
            let mut value = Nullable::<f64>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_f64().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Bit { .. } => {
            let mut value = Nullable::<Bit>::null();
            row.get_data(column_number, &mut value)?;
            column
                .ensure_nullable_bool()
                .push(value.into_opt().map(bit_to_bool));
            Ok(())
        }
        BufferDesc::Date { .. } => {
            let mut value = Nullable::<Date>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_date().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Time { .. } => {
            let mut value = Nullable::<Time>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_time().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Timestamp { .. } => {
            let mut value = Nullable::<Timestamp>::null();
            row.get_data(column_number, &mut value)?;
            column.ensure_nullable_timestamp().push(value.into_opt());
            Ok(())
        }
        BufferDesc::Numeric => {
            Err(anyhow!("ODBC piecewise LOB strategy does not support numeric row buffers").into())
        }
    }
}

#[cfg(feature = "dst_arrow")]
fn push_piecewise_bytes<E>(
    column: &mut OdbcColumn,
    is_not_null: bool,
    bytes: Vec<u8>,
    source_name: &'static str,
    max_str_len_env: &'static str,
    col_index: usize,
    column_name: Option<&str>,
) -> Result<(), E>
where
    E: OdbcCoreError,
{
    let values = column.ensure_bytes();
    if is_not_null {
        if bytes.len() > MAX_STR_LEN {
            let column = column_description(col_index, column_name, None::<()>);
            return Err(anyhow!(
                "{source_name} {column} exceeded the piecewise LOB hard limit \
                 ({actual} bytes fetched, {limit} byte limit); cast/substr the \
                 column in the query or reduce the selected value. {max_str_len_env} \
                 controls the bounded-buffer path only.",
                actual = bytes.len(),
                limit = MAX_STR_LEN
            )
            .into());
        }
        values.push(Some(bytes));
    } else {
        values.push(None);
    }
    Ok(())
}

#[cfg(feature = "dst_arrow")]
fn build_owned_record_batch<TS, E>(
    columns: &[OdbcColumn],
    names: &[String],
    schema: &[TS],
    nrows: usize,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
) -> Result<RecordBatch, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
{
    let mut arrays = Vec::with_capacity(columns.len());
    for (col_index, column) in columns.iter().enumerate() {
        arrays.push(schema[col_index].build_arrow_array_from_owned::<E>(
            column,
            nrows,
            col_index,
            names.get(col_index).map(String::as_str),
            replace_invalid_utf8,
        )?);
    }
    Ok(RecordBatch::try_new(arrow_schema, arrays).map_err(anyhow::Error::from)?)
}

#[cfg(feature = "dst_arrow")]
fn piecewise_fetch_cursor<TS, E, Emit, Cancel>(
    mut cursor: OdbcCursor,
    names: &[String],
    schema: &[TS],
    batch_size: usize,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
    mut emit_batch: Emit,
    should_cancel: Cancel,
) -> Result<(), E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
    Emit: FnMut(RecordBatch) -> Result<bool, E>,
    Cancel: Fn() -> bool,
{
    let mut remaining = MAX_BATCH_BUFFER_BYTES;
    let mut columns = empty_owned_columns(schema.len());
    let mut pending = empty_owned_columns(schema.len());
    let mut nrows = 0usize;
    let mut flush = |columns: &[OdbcColumn], count| {
        let batch = build_owned_record_batch::<TS, E>(
            columns,
            names,
            schema,
            count,
            replace_invalid_utf8,
            Arc::clone(&arrow_schema),
        )?;
        emit_batch(batch)
    };

    while !should_cancel() {
        let Some(mut row) = cursor.next_row()? else {
            break;
        };
        // SQLGetData cannot rewind. Budget one pending row separately so its
        // validity never depends on the size of the preceding rows.
        let mut row_remaining = MAX_BATCH_BUFFER_BYTES;
        for (col_index, (&ty, column)) in schema.iter().zip(&mut pending).enumerate() {
            row_remaining = row_remaining
                .checked_sub(32)
                .ok_or_else(|| anyhow!("piecewise row exceeds budget"))?;
            fetch_piecewise_cell::<TS, E>(
                row_remaining,
                &should_cancel,
                &mut row,
                column,
                ty,
                col_index,
                names.get(col_index).map(String::as_str),
                nrows,
                replace_invalid_utf16,
            )?;
            if let Some(Some(bytes)) = column.bytes(0) {
                row_remaining = row_remaining
                    .checked_sub(bytes.len())
                    .ok_or_else(|| anyhow!("piecewise row exceeds budget"))?;
            }
        }
        let row_bytes = MAX_BATCH_BUFFER_BYTES - row_remaining;
        if row_bytes > remaining {
            if !flush(&columns, nrows)? {
                return Ok(());
            }
            remaining = MAX_BATCH_BUFFER_BYTES;
            columns = empty_owned_columns(schema.len());
            nrows = 0;
        }
        for (column, cell) in columns.iter_mut().zip(&mut pending) {
            column.append_piecewise_row(cell)?;
        }
        remaining -= row_bytes;
        nrows += 1;
        if nrows >= batch_size || remaining <= MAX_BATCH_BUFFER_BYTES / 2 {
            if !flush(&columns, nrows)? {
                return Ok(());
            }
            remaining = MAX_BATCH_BUFFER_BYTES;
            columns = empty_owned_columns(schema.len());
            nrows = 0;
        }
    }

    if nrows > 0 && !should_cancel() {
        flush(&columns, nrows)?;
    }
    Ok(())
}

#[cfg(feature = "dst_arrow")]
fn arrow_fetch_cursor_to_destination<TS, E>(
    cursor: OdbcCursor,
    names: &[String],
    schema: &[TS],
    column_buffer_max_lens: &[usize],
    batch_size: usize,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
    destination: &ArrowDestination,
) -> Result<(), E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
{
    let batch_size = bounded_batch_size(
        TS::source_name(),
        schema,
        column_buffer_max_lens,
        names,
        batch_size,
    )?;
    let buffer = ColumnarAnyBuffer::try_from_descs(
        batch_size,
        schema
            .iter()
            .zip(column_buffer_max_lens)
            .map(|(ty, &max_len)| ty.buffer_desc(max_len)),
    )?;
    let mut cursor = cursor.bind_buffer(buffer)?;

    while let Some(batch) = cursor.fetch_with_truncation_check(true)? {
        let record_batch = build_record_batch::<TS, E>(
            batch,
            names,
            schema,
            replace_invalid_utf16,
            replace_invalid_utf8,
            Arc::clone(&arrow_schema),
        )?;
        destination
            .push_record_batch(record_batch)
            .map_err(anyhow::Error::from)?;
    }
    Ok(())
}

#[cfg(feature = "dst_arrow")]
struct OdbcRecordBatchStreamPlan<TS, E> {
    conn: String,
    queries: Vec<String>,
    cancelled: Arc<AtomicBool>,
    max_str_len: usize,
    lob_strategy: OdbcLobStrategy,
    map_type: Box<dyn Fn(DataType, Nullability, &str) -> Result<TS, E> + Send + Sync>,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Arc<[String]>,
    stream_queue_capacity: usize,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
    _marker: PhantomData<fn() -> E>,
}

#[cfg(feature = "dst_arrow")]
pub(crate) struct OdbcRecordBatchIterator<TS, E> {
    names: Vec<String>,
    arrow_schema: Arc<Schema>,
    receiver: Receiver<Result<RecordBatch, ConnectorXError>>,
    sender: Option<SyncSender<Result<RecordBatch, ConnectorXError>>>,
    worker: Option<thread::JoinHandle<()>>,
    cancelled: Arc<AtomicBool>,
    plan: Option<OdbcRecordBatchStreamPlan<TS, E>>,
}

#[cfg(feature = "dst_arrow")]
impl<TS, E> OdbcRecordBatchIterator<TS, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync + 'static,
    E: OdbcCoreError + Send + 'static,
{
    fn new(
        names: Vec<String>,
        arrow_schema: Arc<Schema>,
        plan: OdbcRecordBatchStreamPlan<TS, E>,
    ) -> Self {
        let (sender, receiver) = sync_channel(plan.stream_queue_capacity);
        Self {
            names,
            arrow_schema,
            receiver,
            sender: Some(sender),
            worker: None,
            cancelled: Arc::clone(&plan.cancelled),
            plan: Some(plan),
        }
    }
}

#[cfg(feature = "dst_arrow")]
impl<TS, E> Drop for OdbcRecordBatchIterator<TS, E> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.sender.take();
    }
}

#[cfg(feature = "dst_arrow")]
impl<TS, E> RecordBatchIterator for OdbcRecordBatchIterator<TS, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync + 'static,
    E: OdbcCoreError + Send + 'static,
{
    fn get_schema(&self) -> (RecordBatch, &[String]) {
        (
            RecordBatch::new_empty(Arc::clone(&self.arrow_schema)),
            &self.names,
        )
    }

    fn prepare(&mut self) {
        let Some(plan) = self.plan.take() else {
            return;
        };
        let Some(sender) = self.sender.take() else {
            return;
        };

        self.worker = Some(thread::spawn(move || {
            let fetch = |query: &String| {
                if plan.cancelled.load(Ordering::Acquire) {
                    return Ok(());
                }
                fetch_arrow_partition::<TS, E, _, _>(
                    &plan.conn,
                    query,
                    plan.max_str_len,
                    plan.lob_strategy,
                    plan.map_type.as_ref(),
                    plan.batch_size,
                    Arc::clone(&plan.connection_limiter),
                    plan.execution_options,
                    Some(&plan.pre_execution_queries),
                    plan.replace_invalid_utf16,
                    plan.replace_invalid_utf8,
                    Arc::clone(&plan.arrow_schema),
                    |batch| Ok(send_stream_message(&sender, &plan.cancelled, Ok(batch))),
                    || plan.cancelled.load(Ordering::Acquire),
                )
            };
            // A backpressured reader must never occupy the shared Rayon pool.
            let workers = plan
                .queries
                .len()
                .min(plan.connection_limiter.max_connections);
            let result = if workers <= 1 {
                plan.queries.iter().try_for_each(fetch)
            } else {
                rayon::ThreadPoolBuilder::new()
                    .num_threads(workers)
                    .build()
                    .map_err(|err| E::from(anyhow!(err)))
                    .and_then(|pool| pool.install(|| plan.queries.par_iter().try_for_each(fetch)))
            };
            if let Err(error) = result {
                plan.cancelled.store(true, Ordering::Release);
                let _ = sender.send(Err(ConnectorXError::Other(anyhow!(
                    "ODBC Arrow stream worker failed: {error:?}"
                ))));
            }
        }));
    }

    fn next_batch(&mut self) -> Option<crate::errors::OutResult<RecordBatch>> {
        if self.plan.is_some() {
            self.prepare();
        }
        match self.receiver.recv() {
            Ok(result) => Some(result.map_err(Into::into)),
            Err(_) => self
                .worker
                .take()
                .and_then(|worker| worker.join().err())
                .map(|_| {
                    Err(ConnectorXError::Other(anyhow!("ODBC Arrow stream worker panicked")).into())
                }),
        }
    }
}

#[cfg(feature = "dst_arrow")]
fn stream_queue_capacity(max_connections: usize, partition_count: usize) -> usize {
    let active_connections = max_connections.min(partition_count.max(1)).max(1);
    active_connections.saturating_mul(2).clamp(1, 4)
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn odbc_record_batch_iter_impl<TS, E>(
    conn: &str,
    _origin_query: Option<String>,
    queries: &[CXQuery<String>],
    max_str_len: usize,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
    lob_strategy: OdbcLobStrategy,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    map_type: impl Fn(DataType, Nullability, &str) -> Result<TS, E> + Send + Sync + 'static,
) -> Result<OdbcRecordBatchIterator<TS, E>, E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync + 'static,
    E: OdbcCoreError + Send + 'static,
{
    let metadata = fetch_metadata_with_data_types::<TS, E, _>(
        TS::source_name(),
        conn,
        queries
            .first()
            .ok_or_else(|| anyhow!("ODBC stream requires at least one query"))?
            .as_ref(),
        max_str_len,
        &connection_limiter,
        execution_options,
        pre_execution_queries,
        &map_type,
    )?;
    let (_, record_schema) = odbc_arrow_schema(&metadata.names, &metadata.schema);
    let cancelled = Arc::new(AtomicBool::new(false));

    let plan = OdbcRecordBatchStreamPlan {
        conn: conn.to_string(),
        queries: queries
            .iter()
            .map(|query| query.as_str().to_string())
            .collect(),
        cancelled,
        max_str_len,
        lob_strategy,
        map_type: Box::new(map_type),
        batch_size,
        stream_queue_capacity: stream_queue_capacity(
            connection_limiter.max_connections,
            queries.len(),
        ),
        connection_limiter,
        execution_options,
        pre_execution_queries: pre_execution_queries
            .map(|queries| Arc::from(queries.to_vec().into_boxed_slice()))
            .unwrap_or_else(|| Arc::from(Vec::<String>::new().into_boxed_slice())),
        replace_invalid_utf16,
        replace_invalid_utf8,
        arrow_schema: Arc::clone(&record_schema),
        _marker: PhantomData,
    };

    Ok(OdbcRecordBatchIterator::new(
        metadata.names,
        record_schema,
        plan,
    ))
}

#[cfg(feature = "dst_arrow")]
fn fetch_arrow_partition<TS, E, Emit, Cancel>(
    conn: &str,
    query: &str,
    max_str_len: usize,
    lob_strategy: OdbcLobStrategy,
    map_type: &dyn Fn(DataType, Nullability, &str) -> Result<TS, E>,
    batch_size: usize,
    connection_limiter: Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre_execution_queries: Option<&[String]>,
    replace_invalid_utf16: bool,
    replace_invalid_utf8: bool,
    arrow_schema: Arc<Schema>,
    mut emit: Emit,
    cancelled: Cancel,
) -> Result<(), E>
where
    TS: OdbcTypePolicy + OdbcArrowPolicy + Send + Sync,
    E: OdbcCoreError + Send,
    Emit: FnMut(RecordBatch) -> Result<bool, E>,
    Cancel: Fn() -> bool,
{
    if cancelled() {
        return Ok(());
    }
    let _connection_permit = connection_limiter.acquire();
    if cancelled() {
        return Ok(());
    }
    let mut cursor = execute_query_with_pre_execution::<E>(
        TS::source_name(),
        conn,
        query,
        execution_options,
        pre_execution_queries,
    )?;
    // Bind from this cursor. The first query establishes the output contract,
    // but neither its maximum widths nor its LOB strategy apply to other SQL.
    let metadata = fetch_metadata_from_cursor::<TS, E, _>(&mut cursor, max_str_len, map_type)?;
    let schema = metadata.schema.as_slice();
    if schema.len() != arrow_schema.fields().len()
        || schema
            .iter()
            .zip(arrow_schema.fields())
            .any(|(ty, field)| &ty.arrow_data_type() != field.data_type())
    {
        return Err(anyhow!("ODBC partition has incompatible Arrow column types").into());
    }
    let names = metadata.names.as_slice();
    if uses_piecewise_lobs(lob_strategy, schema, &metadata.data_types, max_str_len) {
        return piecewise_fetch_cursor::<TS, E, _, _>(
            cursor,
            names,
            schema,
            batch_size,
            replace_invalid_utf16,
            replace_invalid_utf8,
            arrow_schema,
            emit,
            cancelled,
        );
    }
    let column_buffer_max_lens = metadata.column_buffer_max_lens.as_slice();
    let batch_size = bounded_batch_size(
        TS::source_name(),
        schema,
        column_buffer_max_lens,
        names,
        batch_size,
    )?;
    let buffer = ColumnarAnyBuffer::try_from_descs(
        batch_size,
        schema
            .iter()
            .zip(column_buffer_max_lens)
            .map(|(ty, &max_len)| ty.buffer_desc(max_len)),
    )?;
    let mut cursor = cursor.bind_buffer(buffer)?;

    while !cancelled() {
        let Some(batch) = cursor.fetch_with_truncation_check(true)? else {
            break;
        };
        if cancelled() {
            break;
        }
        let record_batch = build_record_batch::<TS, E>(
            batch,
            names,
            schema,
            replace_invalid_utf16,
            replace_invalid_utf8,
            Arc::clone(&arrow_schema),
        )?;
        if !emit(record_batch)? {
            break;
        }
    }
    Ok(())
}

#[cfg(feature = "dst_arrow")]
fn send_stream_message(
    sender: &SyncSender<Result<RecordBatch, ConnectorXError>>,
    cancelled: &AtomicBool,
    message: Result<RecordBatch, ConnectorXError>,
) -> bool {
    if cancelled.load(Ordering::Acquire) {
        return false;
    }
    match sender.send(message) {
        Ok(()) => true,
        Err(_) => {
            cancelled.store(true, Ordering::Release);
            false
        }
    }
}
