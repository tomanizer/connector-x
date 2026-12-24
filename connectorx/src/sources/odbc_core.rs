//! ODBC execution, columnar buffers, conversion, and Arrow reads.

#[cfg(feature = "dst_arrow")]
mod arrow_read;
mod convert;
#[cfg(test)]
mod tests;

#[cfg(feature = "dst_arrow")]
pub(crate) use arrow_read::{ArrowRead, OdbcRead};
pub(crate) use convert::*;

use crate::sources::odbc::OdbcOptions;
use std::{
    borrow::Cow,
    convert::TryFrom,
    fmt::Debug,
    marker::PhantomData,
    num::{NonZeroUsize, ParseFloatError},
    sync::{Arc, Condvar, Mutex, MutexGuard},
};

use anyhow::anyhow;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use odbc_api::handles::StatementConnection;
use odbc_api::sys::{Date, Time, Timestamp};
use odbc_api::{
    buffers::{AnySlice, BufferDesc, ColumnarAnyBuffer, Indicator, TextRowSet},
    environment, Bit, BlockCursor, Connection, ConnectionOptions, Cursor, CursorImpl, DataType,
    Environment, Nullability, ResultSetMetadata,
};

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
/// Fetch strategy for variable-length Arrow columns.
pub enum OdbcLobStrategy {
    #[default]
    /// Use bounded rowsets and reject truncation.
    Bounded,
    /// Read large or unknown-length values in chunks with SQLGetData.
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

pub(crate) struct ResolvedOdbcRuntimeOptions {
    pub(crate) connection_limiter: Arc<OdbcConnectionLimiter>,
    pub(crate) execution_options: OdbcExecutionOptions,
    pub(crate) replace_invalid_utf16: bool,
    pub(crate) replace_invalid_utf8: bool,
}

pub(crate) fn resolve_runtime_options(
    params: Option<&[(String, String)]>,
    options: &OdbcOptions,
    default_max_connections: usize,
) -> Result<ResolvedOdbcRuntimeOptions, anyhow::Error> {
    let replace_invalid_utf16 = params
        .map(|params| param_bool_param(params, REPLACE_INVALID_UTF16_PARAM))
        .transpose()?
        .flatten()
        .unwrap_or(options.replace_invalid_utf16);
    let replace_invalid_utf8 = params
        .map(|params| param_bool_param(params, REPLACE_INVALID_UTF8_PARAM))
        .transpose()?
        .flatten()
        .unwrap_or(options.replace_invalid_utf8);
    let max_connections = params
        .map(|params| param_usize_param(params, MAX_CONNECTIONS_PARAM))
        .transpose()?
        .flatten()
        .or(options.max_connections);
    Ok(ResolvedOdbcRuntimeOptions {
        connection_limiter: connection_limiter(max_connections, default_max_connections)?,
        execution_options: execution_options_from_params(params, options)?,
        replace_invalid_utf16,
        replace_invalid_utf8,
    })
}

pub(crate) fn execution_options_from_params(
    params: Option<&[(String, String)]>,
    options: &OdbcOptions,
) -> Result<OdbcExecutionOptions, anyhow::Error> {
    OdbcExecutionOptions::new(
        params
            .map(|params| param_u32_param(params, LOGIN_TIMEOUT_SECS_PARAM))
            .transpose()?
            .flatten()
            .or(options.login_timeout_secs),
        params
            .map(|params| param_usize_param(params, QUERY_TIMEOUT_SECS_PARAM))
            .transpose()?
            .flatten()
            .or(options.query_timeout_secs),
    )
}

pub trait OdbcCoreError:
    From<ConnectorXError>
    + From<odbc_api::Error>
    + From<anyhow::Error>
    + From<ParseFloatError>
    + From<chrono::ParseError>
    + Send
    + Debug
{
    fn get_nrows_failed() -> Self;
    fn no_result_set() -> Self;
    fn parse_value(value: String, ty: &'static str) -> Self;
    fn connection_timeout(source_name: &'static str, timeout_secs: u32, cause: String) -> Self;
    fn query_timeout(source_name: &'static str, timeout_secs: usize, cause: String) -> Self;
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

fn fetch_count<E>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    connection_limiter: &Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre: &[String],
) -> Result<usize, E>
where
    E: OdbcCoreError,
{
    let count = crate::sql_odbc::count_query(&CXQuery::naked(query))?;
    fetch_count_query(
        source_name,
        conn,
        count.as_str(),
        connection_limiter,
        execution_options,
        pre,
    )
}

pub(crate) struct OdbcSourceState<TS, E> {
    pub(crate) conn: String,
    pub(crate) origin_query: Option<String>,
    pub(crate) queries: Vec<CXQuery<String>>,
    pub(crate) pre_execution_queries: Arc<[String]>,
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
            pre_execution_queries: Arc::from([]),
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

        // Dispatcher needs a schema before it partitions its input. Describe
        // the prepared statement so a probe does not run the first query.
        let _permit = self.connection_limiter.acquire();
        let connection = connect::<E>(TS::source_name(), &self.conn, self.execution_options)?;
        execute_pre_execution_queries::<E>(
            TS::source_name(),
            &connection,
            self.execution_options,
            Some(&self.pre_execution_queries),
        )?;
        let mut statement = connection.prepare(self.queries[0].as_str())?;
        let metadata =
            fetch_metadata_from_cursor::<TS, E, _>(&mut statement, self.max_str_len, map_type)?;
        if metadata.schema.is_empty() {
            return Err(anyhow!(
                "driver cannot describe this prepared statement, use get_arrow for cursor metadata"
            )
            .into());
        }
        self.names = metadata.names;
        self.schema = metadata.schema;
        Ok(())
    }

    pub(crate) fn result_rows(&mut self) -> Result<Option<usize>, E> {
        match &self.origin_query {
            Some(query) => Ok(Some(fetch_count::<E>(
                TS::source_name(),
                &self.conn,
                query,
                &self.connection_limiter,
                self.execution_options,
                &self.pre_execution_queries,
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

    pub(crate) fn partition(self) -> Vec<OdbcSourcePartition<TS, E>> {
        let names: Arc<[String]> = self.names.into();
        let schema: Arc<[TS]> = self.schema.into();
        let conn: Arc<str> = self.conn.into();
        self.queries
            .into_iter()
            .map(|query| OdbcSourcePartition {
                conn: Arc::clone(&conn),
                query,
                names: Arc::clone(&names),
                schema: Arc::clone(&schema),
                max_str_len: self.max_str_len,
                nrows: 0,
                ncols: schema.len(),
                batch_size: self.batch_size,
                connection_limiter: Arc::clone(&self.connection_limiter),
                execution_options: self.execution_options,
                pre_execution_queries: Arc::clone(&self.pre_execution_queries),
                replace_invalid_utf16: self.replace_invalid_utf16,
                replace_invalid_utf8: self.replace_invalid_utf8,
                _marker: PhantomData,
            })
            .collect()
    }
}

/// A single ODBC query with its connection and batch limits.
pub struct OdbcSourcePartition<TS, E> {
    conn: Arc<str>,
    pre_execution_queries: Arc<[String]>,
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
    _marker: PhantomData<E>,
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
        let cquery = crate::sql_odbc::count_query(&self.query)?;
        self.nrows = fetch_count_query::<E>(
            TS::source_name(),
            &self.conn,
            cquery.as_str(),
            &self.connection_limiter,
            self.execution_options,
            &self.pre_execution_queries,
        )?;
        Ok(())
    }

    fn parser(&mut self) -> Result<Self::Parser<'_>, Self::Error> {
        let connection_permit = self.connection_limiter.acquire();
        let mut cursor = execute_query_with_pre_execution::<E>(
            TS::source_name(),
            &self.conn,
            self.query.as_str(),
            self.execution_options,
            Some(&self.pre_execution_queries),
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

/// Parser that owns the bound rowset and connection permit.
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

    pub(crate) fn current_type(&self) -> Result<TS, E> {
        self.schema
            .get(self.current_cell % self.ncols.max(1))
            .copied()
            .ok_or_else(|| anyhow!("ODBC result has no columns").into())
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
                self.batch.replace_column::<TS, E>(
                    col_index,
                    batch.column(col_index),
                    self.names.get(col_index).map(String::as_str),
                    self.schema.get(col_index).copied(),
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

    fn replace_column<TS: OdbcTypePolicy, E: OdbcCoreError>(
        &mut self,
        col_index: usize,
        column: AnySlice<'_>,
        column_name: Option<&str>,
        column_type: Option<TS>,
        replace_invalid_utf16: bool,
    ) -> Result<(), E> {
        let source_name = TS::source_name();
        let max_str_len_env = TS::max_str_len_env();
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
                for (row_index, value) in values.iter_mut().enumerate() {
                    match view.get(row_index) {
                        Some(chars) => {
                            let slot = value.get_or_insert_with(Vec::new);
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
                        None => *value = None,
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

#[cfg(feature = "dst_arrow")]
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
    let mut byte_offset = 0;
    let mut warned = false;
    for scalar in char::decode_utf16(chars.iter().copied()) {
        let ch = match scalar {
            Ok(ch) => ch,
            Err(err) if !replace_invalid_utf16 => {
                return Err(E::invalid_utf16(
                    source_name,
                    column_name,
                    row_index,
                    byte_offset,
                    err.unpaired_surrogate(),
                ));
            }
            Err(_) => {
                if !warned {
                    let column = column_description(col_index, column_name, None::<()>);
                    log::warn!("{source_name} {column} row_index={row_index} invalid UTF-16 at byte_offset={byte_offset}, replacing with U+FFFD");
                    warned = true;
                }
                char::REPLACEMENT_CHARACTER
            }
        };
        byte_offset += ch.len_utf16() * 2;
        output.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
    }
    Ok(())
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
    for (row_index, value) in values.iter_mut().enumerate() {
        match get(row_index) {
            Some(bytes) => {
                let slot = value.get_or_insert_with(Vec::new);
                slot.clear();
                slot.extend_from_slice(bytes);
            }
            None => *value = None,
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
    #[cfg(feature = "dst_arrow")]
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
                            timeout_secs,
                            odbc_error_message(&error),
                        ));
                    }
                }
                return Err(anyhow!(
                    "{source_name} pre_execution_query[{idx}] failed ({})",
                    odbc_error_message(&error)
                )
                .into());
            }
        }
    }

    Ok(())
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
        Ok(None) => Err(E::no_result_set()),
        Err(error_with_connection) => {
            let error = error_with_connection.error;
            if let Some(timeout_secs) = execution_options.query_timeout_secs {
                if is_odbc_timeout_error(&error) {
                    return Err(E::query_timeout(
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

// Driver messages can echo credentials, query text and values. Keep stable
// diagnostic codes only, even when the error is printed with Debug.
pub(crate) fn odbc_error_message(error: &odbc_api::Error) -> String {
    match error {
        odbc_api::Error::Diagnostics { record, .. } => format!(
            "SQLSTATE {}, native code {}",
            String::from_utf8_lossy(&record.state.0),
            record.native_error
        ),
        _ => "no SQLSTATE".into(),
    }
}

fn is_odbc_timeout_error(error: &odbc_api::Error) -> bool {
    is_odbc_timeout_message(&error.to_string())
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
    #[cfg(feature = "dst_arrow")]
    pub(crate) column_buffer_max_lens: Vec<usize>,
    #[cfg(feature = "dst_arrow")]
    pub(crate) data_types: Vec<DataType>,
}

fn fetch_metadata_from_cursor<T, E, F>(
    cursor: &mut impl ResultSetMetadata,
    _default_max_len: usize,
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
    let mut names = Vec::with_capacity(ncols as usize);
    let mut schema = Vec::with_capacity(ncols as usize);
    #[cfg(feature = "dst_arrow")]
    let mut buffer_max_lens = Vec::with_capacity(ncols as usize);
    #[cfg(feature = "dst_arrow")]
    let mut data_types = Vec::with_capacity(ncols as usize);
    for col in 1..=ncols {
        let column_name = cursor.col_name(col)?;
        let data_type = cursor.col_data_type(col)?;
        // Some drivers return the timestamp display width for SQL_DESC_PRECISION.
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
        let ty = map_type(data_type, nullability, &column_name)?;
        #[cfg(feature = "dst_arrow")]
        buffer_max_lens.push(ty.buffer_max_len(data_type, _default_max_len));
        schema.push(ty);
        names.push(column_name);
        #[cfg(feature = "dst_arrow")]
        data_types.push(data_type);
    }

    Ok(OdbcMetadata {
        names,
        schema,
        #[cfg(feature = "dst_arrow")]
        column_buffer_max_lens: buffer_max_lens,
        #[cfg(feature = "dst_arrow")]
        data_types,
    })
}

pub(crate) fn fetch_count_query<E>(
    source_name: &'static str,
    conn: &str,
    query: &str,
    connection_limiter: &Arc<OdbcConnectionLimiter>,
    execution_options: OdbcExecutionOptions,
    pre: &[String],
) -> Result<usize, E>
where
    E: OdbcCoreError,
{
    let _connection_permit = connection_limiter.acquire();
    let mut cursor = execute_query_with_pre_execution::<E>(
        source_name,
        conn,
        query,
        execution_options,
        Some(pre),
    )?;
    let buffer = TextRowSet::for_cursor(1, &mut cursor, Some(64))?;
    let mut cursor = cursor.bind_buffer(buffer)?;
    let batch = cursor
        .fetch_with_truncation_check(true)?
        .ok_or_else(E::get_nrows_failed)?;
    let raw_value = batch.at(0, 0).ok_or_else(E::get_nrows_failed)?;
    let parsed_value = parse_i64_with_ty::<E>(raw_value, "usize")?;
    usize::try_from(parsed_value).map_err(|_| E::parse_value(bytes_to_string(raw_value), "usize"))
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

#[cfg(feature = "dst_arrow")]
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

pub(crate) use impl_bool_produce;
pub(crate) use impl_bytes_clone_produce;
pub(crate) use impl_parse_from_cell;
pub(crate) use impl_string_produce;
