//! Source implementation for generic ODBC.

mod errors;
mod typesystem;

pub use self::errors::OdbcSourceError;
pub use self::typesystem::OdbcTypeSystem;
pub use crate::sources::odbc_core::OdbcLobStrategy;

use self::typesystem::ODBC_UNKNOWN_TYPE_FALLBACK_ENV;
use crate::{
    data_order::DataOrder,
    errors::ConnectorXError,
    sources::{
        odbc_common::{
            connection_query_pairs, is_connector_option_key, is_raw_odbc_conn_string,
            is_valid_odbc_key, param_value, push_odbc_pair, url_query_pairs,
        },
        odbc_core::{self, OdbcCoreError, OdbcExecutionOptions, OdbcTypePolicy},
        Source,
    },
    sql::CXQuery,
};
#[cfg(feature = "dst_arrow")]
use crate::{
    errors::{ConnectorXOutError, OutResult},
    source_router::{SourceConn, SourceType},
};
use anyhow::anyhow;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use fehler::{throw, throws};
use odbc_api::buffers::BufferDesc;
use url::Url;
use urlencoding::decode;

const ODBC_DEFAULT_BATCH_SIZE: usize = 1024;
const ODBC_DEFAULT_MAX_STR_LEN: usize = 1024;

/// Parser over a partition of ODBC rowsets.
pub type OdbcSourceParser = odbc_core::OdbcParser<OdbcTypeSystem, OdbcSourceError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Resource limits and conversions for an ODBC read.
pub struct OdbcOptions {
    /// Maximum rows per rowset, reduced when driver buffers require it.
    pub batch_size: usize,
    /// Fallback length for variable-width columns when the driver gives no length.
    pub max_str_len: usize,
    /// Maximum simultaneous connections for this read, capped at eight.
    pub max_connections: Option<usize>,
    /// Login timeout to request from the driver, in seconds.
    pub login_timeout_secs: Option<u32>,
    /// Statement timeout to request from the driver, in seconds.
    pub query_timeout_secs: Option<usize>,
    /// How Arrow reads long values.
    pub lob_strategy: OdbcLobStrategy,
    /// Request text from the driver for otherwise unsupported types.
    pub unknown_type_fallback_to_varchar: bool,
    /// Replace unpaired UTF-16 surrogates with U+FFFD instead of failing.
    pub replace_invalid_utf16: bool,
    /// Replace invalid UTF-8 sequences with U+FFFD instead of failing.
    pub replace_invalid_utf8: bool,
}

impl OdbcOptions {
    /// Read ODBC settings from the environment with the documented defaults.
    pub fn from_env() -> Self {
        Self {
            batch_size: odbc_core::env_usize("ODBC_BATCH_SIZE").unwrap_or(ODBC_DEFAULT_BATCH_SIZE),
            max_str_len: odbc_core::env_usize(OdbcTypeSystem::max_str_len_env())
                .unwrap_or(ODBC_DEFAULT_MAX_STR_LEN),
            max_connections: odbc_core::env_usize("ODBC_MAX_CONNECTIONS"),
            login_timeout_secs: odbc_core::env_u32("ODBC_LOGIN_TIMEOUT_SECS"),
            query_timeout_secs: odbc_core::env_usize("ODBC_QUERY_TIMEOUT_SECS"),
            lob_strategy: odbc_core::env_lob_strategy("ODBC_LOB_STRATEGY").unwrap_or_default(),
            unknown_type_fallback_to_varchar: odbc_core::env_bool(ODBC_UNKNOWN_TYPE_FALLBACK_ENV)
                .unwrap_or(false),
            replace_invalid_utf16: false,
            replace_invalid_utf8: false,
        }
    }
}

fn validate_odbc_options(options: &OdbcOptions) -> Result<(), anyhow::Error> {
    odbc_core::validate_batch_and_buffer_limits(
        OdbcTypeSystem::source_name(),
        "ODBC_BATCH_SIZE",
        options.batch_size,
        OdbcTypeSystem::max_str_len_env(),
        options.max_str_len,
    )
}

impl Default for OdbcOptions {
    fn default() -> Self {
        Self {
            batch_size: ODBC_DEFAULT_BATCH_SIZE,
            max_str_len: ODBC_DEFAULT_MAX_STR_LEN,
            max_connections: None,
            login_timeout_secs: None,
            query_timeout_secs: None,
            lob_strategy: OdbcLobStrategy::Bounded,
            unknown_type_fallback_to_varchar: false,
            replace_invalid_utf16: false,
            replace_invalid_utf8: false,
        }
    }
}

/// Source for a driver-manager connection string or an ODBC URL.
pub struct OdbcSource {
    state: odbc_core::OdbcSourceState<OdbcTypeSystem, OdbcSourceError>,
}

impl OdbcSource {
    #[throws(OdbcSourceError)]
    /// Configure up to `nconn` connections using [`OdbcOptions::from_env`].
    pub fn new(conn: &str, nconn: usize) -> Self {
        Self::with_options(conn, nconn, OdbcOptions::from_env())?
    }

    #[throws(OdbcSourceError)]
    /// Configure a source with per-read limits and conversions.
    pub fn with_options(conn: &str, nconn: usize, options: OdbcOptions) -> Self {
        validate_odbc_options(&options)?;
        let params = connection_query_pairs(conn)?;
        let params = params.as_deref();
        let runtime_options = odbc_core::resolve_runtime_options(params, &options, nconn)?;
        Self {
            state: odbc_core::OdbcSourceState::new(
                odbc_conn_string(conn)?,
                options.batch_size,
                options.max_str_len,
                options.unknown_type_fallback_to_varchar,
                runtime_options,
            ),
        }
    }
}

/// One query handled by the ODBC row dispatcher.
pub type OdbcSourcePartition = odbc_core::OdbcSourcePartition<OdbcTypeSystem, OdbcSourceError>;

impl Source for OdbcSource {
    const DATA_ORDERS: &'static [DataOrder] = &[DataOrder::RowMajor];
    type Partition = OdbcSourcePartition;
    type TypeSystem = OdbcTypeSystem;
    type Error = OdbcSourceError;

    #[throws(OdbcSourceError)]
    fn set_data_order(&mut self, data_order: DataOrder) {
        if !matches!(data_order, DataOrder::RowMajor) {
            throw!(ConnectorXError::UnsupportedDataOrder(data_order));
        }
    }

    fn set_queries<Q: ToString>(&mut self, queries: &[CXQuery<Q>]) {
        self.state.set_queries(queries);
    }

    fn set_origin_query(&mut self, query: Option<String>) {
        self.state.set_origin_query(query);
    }

    fn set_pre_execution_queries(&mut self, queries: Option<&[String]>) {
        self.state.pre_execution_queries = queries.unwrap_or_default().into();
    }

    #[throws(OdbcSourceError)]
    fn fetch_metadata(&mut self) {
        let unknown_type_fallback_to_varchar = self.state.unknown_type_fallback_to_varchar;
        self.state
            .fetch_metadata(|data_type, nullability, column_name| {
                OdbcTypeSystem::from_odbc(
                    data_type,
                    nullability,
                    column_name,
                    unknown_type_fallback_to_varchar,
                )
                .map_err(Into::into)
            })?;
    }

    #[throws(OdbcSourceError)]
    fn result_rows(&mut self) -> Option<usize> {
        self.state.result_rows()?
    }

    fn names(&self) -> Vec<String> {
        self.state.names()
    }

    fn schema(&self) -> Vec<Self::TypeSystem> {
        self.state.schema()
    }

    #[throws(OdbcSourceError)]
    fn partition(self) -> Vec<Self::Partition> {
        self.state.partition()
    }
}

#[cfg(feature = "dst_arrow")]
pub(crate) fn arrow_read(
    source: &SourceConn,
    queries: &[CXQuery<String>],
    batch_size: Option<usize>,
    pre_execution_queries: Option<&[String]>,
) -> OutResult<odbc_core::ArrowRead> {
    if source.proto != "binary" {
        return Err(ConnectorXOutError::protocol_not_supported(
            &source.proto,
            SourceType::Odbc,
            &["binary"],
        ));
    }
    let conn = &source.conn;
    let mut options = OdbcOptions::from_env();
    if let Some(rows) = batch_size {
        options.batch_size = rows;
    }
    validate_odbc_options(&options)?;
    let params = url_query_pairs(conn)?;
    options.lob_strategy =
        odbc_core::lob_strategy_from_params(Some(&params), options.lob_strategy)?;
    let runtime = odbc_core::resolve_runtime_options(Some(&params), &options, queries.len())?;
    let read = odbc_core::OdbcRead {
        conn: odbc_conn_string(conn.as_str())?,
        options,
        runtime,
        pre_execution_queries: pre_execution_queries.unwrap_or_default().to_vec(),
    };
    Ok(read.start(queries)?)
}

impl OdbcCoreError for OdbcSourceError {
    fn get_nrows_failed() -> Self {
        Self::GetNRowsFailed
    }

    fn no_result_set() -> Self {
        Self::NoResultSet
    }

    fn parse_value(_: String, ty: &'static str) -> Self {
        Self::ParseValue { ty }
    }

    fn connection_timeout(source_name: &'static str, timeout_secs: u32, cause: String) -> Self {
        Self::ConnectionTimeout {
            source_name,
            timeout_secs,
            cause,
        }
    }

    fn query_timeout(source_name: &'static str, timeout_secs: usize, cause: String) -> Self {
        Self::QueryTimeout {
            source_name,
            timeout_secs,
            cause,
        }
    }

    fn invalid_partition_bound(
        source_name: &'static str,
        column_name: &str,
        bound_name: &'static str,
        _: String,
        reason: &'static str,
    ) -> Self {
        Self::InvalidPartitionBound {
            source_name,
            column_name: column_name.to_string(),
            bound_name,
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

impl OdbcTypePolicy for OdbcTypeSystem {
    fn source_name() -> &'static str {
        "Odbc"
    }

    fn max_str_len_env() -> &'static str {
        "ODBC_MAX_STR_LEN"
    }

    fn nullable(self) -> bool {
        match self {
            OdbcTypeSystem::TinyInt(nullable)
            | OdbcTypeSystem::SmallInt(nullable)
            | OdbcTypeSystem::Int(nullable)
            | OdbcTypeSystem::BigInt(nullable)
            | OdbcTypeSystem::Real(nullable)
            | OdbcTypeSystem::Double(nullable)
            | OdbcTypeSystem::Numeric(nullable, ..)
            | OdbcTypeSystem::Decimal(nullable, ..)
            | OdbcTypeSystem::Bit(nullable)
            | OdbcTypeSystem::Char(nullable)
            | OdbcTypeSystem::Varchar(nullable)
            | OdbcTypeSystem::Text(nullable)
            | OdbcTypeSystem::WChar(nullable)
            | OdbcTypeSystem::WVarchar(nullable)
            | OdbcTypeSystem::WText(nullable)
            | OdbcTypeSystem::Binary(nullable)
            | OdbcTypeSystem::Date(nullable)
            | OdbcTypeSystem::Time(nullable)
            | OdbcTypeSystem::Timestamp(nullable) => nullable,
        }
    }

    fn buffer_desc(self, max_str_len: usize) -> BufferDesc {
        let nullable = self.nullable();
        match self {
            OdbcTypeSystem::TinyInt(_) => BufferDesc::U8 { nullable },
            OdbcTypeSystem::SmallInt(_) => BufferDesc::I16 { nullable },
            OdbcTypeSystem::Int(_) => BufferDesc::I32 { nullable },
            OdbcTypeSystem::BigInt(_) => BufferDesc::I64 { nullable },
            OdbcTypeSystem::Real(_) => BufferDesc::F32 { nullable },
            OdbcTypeSystem::Double(_) => BufferDesc::F64 { nullable },
            OdbcTypeSystem::Bit(_) => BufferDesc::Bit { nullable },
            OdbcTypeSystem::Numeric(..)
            | OdbcTypeSystem::Decimal(..)
            | OdbcTypeSystem::Char(_)
            | OdbcTypeSystem::Varchar(_)
            | OdbcTypeSystem::Text(_) => BufferDesc::Text { max_str_len },
            OdbcTypeSystem::WChar(_) | OdbcTypeSystem::WVarchar(_) | OdbcTypeSystem::WText(_) => {
                BufferDesc::WText { max_str_len }
            }
            OdbcTypeSystem::Binary(_) => BufferDesc::Binary {
                max_bytes: max_str_len,
            },
            OdbcTypeSystem::Date(_) => BufferDesc::Date { nullable },
            OdbcTypeSystem::Time(_) => BufferDesc::Text { max_str_len: 32 },
            OdbcTypeSystem::Timestamp(_) => BufferDesc::Timestamp { nullable },
        }
    }
}

impl<'r> crate::sources::Produce<'r, Option<i128>> for OdbcSourceParser {
    type Error = OdbcSourceError;

    fn produce(&'r mut self) -> Result<Option<i128>, Self::Error> {
        let (OdbcTypeSystem::Decimal(_, precision, scale)
        | OdbcTypeSystem::Numeric(_, precision, scale)) = self.current_type()?
        else {
            return Err(anyhow!("expected an ODBC decimal column").into());
        };
        self.next_bytes::<i128>()?
            .map(|bytes| odbc_core::parse_decimal_mantissa(bytes, precision, scale as u8))
            .transpose()
    }
}

impl<'r> crate::sources::Produce<'r, i128> for OdbcSourceParser {
    type Error = OdbcSourceError;

    fn produce(&'r mut self) -> Result<i128, Self::Error> {
        <Self as crate::sources::Produce<Option<i128>>>::produce(self)?
            .ok_or_else(|| anyhow!("unexpected NULL in ODBC decimal column").into())
    }
}

odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, u8, "u8", cell_u8);
odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, i16, "i16", cell_i16);
odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, i32, "i32", cell_i32);
odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, i64, "i64", cell_i64);
odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, f32, "f32", cell_f32);
odbc_core::impl_parse_from_cell!(OdbcSourceParser, OdbcSourceError, f64, "f64", cell_f64);
odbc_core::impl_parse_from_cell!(
    OdbcSourceParser,
    OdbcSourceError,
    NaiveDate,
    "NaiveDate",
    cell_date
);
odbc_core::impl_parse_from_cell!(
    OdbcSourceParser,
    OdbcSourceError,
    NaiveTime,
    "NaiveTime",
    cell_time
);
odbc_core::impl_parse_from_cell!(
    OdbcSourceParser,
    OdbcSourceError,
    NaiveDateTime,
    "NaiveDateTime",
    cell_timestamp
);
odbc_core::impl_bool_produce!(OdbcSourceParser, OdbcSourceError);
odbc_core::impl_string_produce!(OdbcSourceParser, OdbcSourceError);
odbc_core::impl_bytes_clone_produce!(OdbcSourceParser, OdbcSourceError);

pub(crate) fn fetch_i64_pair(
    conn: &str,
    query: &str,
    column_name: &str,
    execution_options: OdbcExecutionOptions,
    pre: Option<&[String]>,
) -> Result<(i64, i64), OdbcSourceError> {
    odbc_core::fetch_i64_pair::<OdbcSourceError>(
        conn,
        query,
        OdbcTypeSystem::source_name(),
        column_name,
        execution_options,
        pre,
    )
}

#[throws(OdbcSourceError)]
pub(crate) fn odbc_execution_options(conn: &str, options: OdbcOptions) -> OdbcExecutionOptions {
    let params = connection_query_pairs(conn)?;
    odbc_core::execution_options_from_params(params.as_deref(), &options)?
}

#[throws(OdbcSourceError)]
/// Convert an ODBC URL to a driver-manager string. The result can contain credentials.
pub fn odbc_conn_string(conn: &str) -> String {
    if conn.contains('\0') {
        throw!(anyhow!("ODBC connection strings cannot contain NUL bytes"));
    }
    if is_raw_odbc_conn_string(conn) {
        return conn.to_string();
    }

    let url = Url::parse(conn)?;
    if url.scheme().split('+').next() != Some("odbc") || url.fragment().is_some() {
        throw!(anyhow!("expected an ODBC URL without a fragment"));
    }
    let params = url_query_pairs(&url)?;

    if let Some(raw_conn) = param_value(&params, "odbc_connect") {
        if !is_raw_odbc_conn_string(raw_conn) {
            throw!(anyhow!(
                "odbc_connect must contain a raw ODBC connection string starting with Driver=, DSN=, FileDSN=, or Database="
            ));
        }
        if url.host().is_some()
            || !url.path().trim_matches('/').is_empty()
            || params.iter().any(|(key, _)| {
                !is_connector_option_key(key) && !key.eq_ignore_ascii_case("odbc_connect")
            })
        {
            throw!(anyhow!(
                "odbc_connect cannot be combined with other connection attributes"
            ));
        }
        return raw_conn.to_string();
    }

    let driver = param_value(&params, "driver");
    let dsn = param_value(&params, "dsn");
    if driver.is_some() == dsn.is_some()
        || driver.or(dsn).is_none_or(|value| value.trim().is_empty())
    {
        throw!(anyhow!(
            "ODBC URLs require exactly one nonempty driver or dsn"
        ));
    }

    let database = decode(url.path().trim_start_matches('/'))?.into_owned();
    let username = decode(url.username())?.into_owned();
    let password = decode(url.password().unwrap_or(""))?.into_owned();
    let server_key = param_value(&params, "server_key").unwrap_or("Server");
    if !is_valid_odbc_key(server_key)
        || is_connector_option_key(server_key)
        || [
            "driver",
            "dsn",
            "filedsn",
            "uid",
            "pwd",
            "database",
            "port",
            "odbc_connect",
        ]
        .iter()
        .any(|key| server_key.eq_ignore_ascii_case(key))
    {
        throw!(anyhow!("invalid ODBC server key"));
    }

    let mut ret = String::new();
    let mut seen = std::collections::HashSet::new();
    let mut append = |key: &str, value: &str| -> anyhow::Result<()> {
        if value.contains('\0')
            || !seen.insert(key.to_ascii_lowercase())
            || key.eq_ignore_ascii_case("filedsn")
        {
            return Err(anyhow!("invalid or duplicate ODBC connection attribute"));
        }
        push_odbc_pair(&mut ret, key, value);
        Ok(())
    };
    if let Some(dsn) = dsn {
        append("DSN", dsn)?;
    } else if let Some(driver) = driver {
        append("Driver", driver)?;
    }
    if let Some(host) = url.host_str() {
        append(server_key, decode(host)?.as_ref())?;
    }
    if let Some(port) = url.port() {
        append("Port", &port.to_string())?;
    }
    if !database.is_empty() {
        append("Database", &database)?;
    }
    if !username.is_empty() {
        append("UID", &username)?;
    }
    if !password.is_empty() {
        append("PWD", &password)?;
    }
    for (key, value) in &params {
        if !is_connector_option_key(key)
            && !matches!(
                key.to_ascii_lowercase().as_str(),
                "driver" | "dsn" | "server_key"
            )
        {
            append(key, value)?;
        }
    }
    ret
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn with_options_keeps_per_source_limits() {
        let conn = "Driver={SQLite3};Database=:memory:;";
        let small = OdbcSource::with_options(
            conn,
            1,
            OdbcOptions {
                batch_size: 2,
                max_str_len: 8,
                max_connections: Some(1),
                login_timeout_secs: Some(5),
                query_timeout_secs: Some(30),
                lob_strategy: OdbcLobStrategy::Piecewise,
                unknown_type_fallback_to_varchar: true,
                replace_invalid_utf16: true,
                replace_invalid_utf8: true,
            },
        )
        .unwrap();
        let large = OdbcSource::with_options(
            conn,
            1,
            OdbcOptions {
                batch_size: 32,
                max_str_len: 4096,
                max_connections: Some(4),
                login_timeout_secs: None,
                query_timeout_secs: None,
                lob_strategy: OdbcLobStrategy::Bounded,
                unknown_type_fallback_to_varchar: false,
                replace_invalid_utf16: false,
                replace_invalid_utf8: false,
            },
        )
        .unwrap();

        assert_eq!(small.state.batch_size, 2);
        assert_eq!(small.state.max_str_len, 8);
        assert_eq!(small.state.connection_limiter.max_connections(), 1);
        assert_eq!(small.state.execution_options.login_timeout_secs, Some(5));
        assert_eq!(small.state.execution_options.query_timeout_secs, Some(30));
        assert!(small.state.unknown_type_fallback_to_varchar);
        assert!(small.state.replace_invalid_utf16);
        assert!(small.state.replace_invalid_utf8);
        assert_eq!(large.state.batch_size, 32);
        assert_eq!(large.state.max_str_len, 4096);
        assert_eq!(large.state.connection_limiter.max_connections(), 4);
        assert_eq!(
            large.state.execution_options,
            OdbcExecutionOptions::default()
        );
        assert!(!large.state.unknown_type_fallback_to_varchar);
        assert!(!large.state.replace_invalid_utf16);
        assert!(!large.state.replace_invalid_utf8);
    }

    #[test]
    fn default_options_match_previous_defaults() {
        assert_eq!(
            OdbcOptions::default(),
            OdbcOptions {
                batch_size: ODBC_DEFAULT_BATCH_SIZE,
                max_str_len: ODBC_DEFAULT_MAX_STR_LEN,
                max_connections: None,
                login_timeout_secs: None,
                query_timeout_secs: None,
                lob_strategy: OdbcLobStrategy::Bounded,
                unknown_type_fallback_to_varchar: false,
                replace_invalid_utf16: false,
                replace_invalid_utf8: false,
            }
        );
    }

    #[test]
    fn rejects_oversized_batch_and_buffer_options() {
        let conn = "Driver={SQLite3};Database=:memory:;";
        let too_many_rows = match OdbcSource::with_options(
            conn,
            1,
            OdbcOptions {
                batch_size: odbc_core::MAX_BATCH_SIZE + 1,
                ..OdbcOptions::default()
            },
        ) {
            Ok(_) => panic!("expected oversized ODBC batch size to fail"),
            Err(err) => err.to_string(),
        };
        assert!(
            too_many_rows.contains("ODBC_BATCH_SIZE"),
            "{}",
            too_many_rows
        );

        let too_much_buffer = match OdbcSource::with_options(
            conn,
            1,
            OdbcOptions {
                max_str_len: odbc_core::MAX_STR_LEN + 1,
                ..OdbcOptions::default()
            },
        ) {
            Ok(_) => panic!("expected oversized ODBC max string length to fail"),
            Err(err) => err.to_string(),
        };
        assert!(
            too_much_buffer.contains("ODBC_MAX_STR_LEN"),
            "{}",
            too_much_buffer
        );
    }

    #[test]
    fn fetch_metadata_without_queries_returns_error() {
        let mut source = OdbcSource::with_options(
            "Driver={SQLite3};Database=:memory:;",
            1,
            OdbcOptions::default(),
        )
        .unwrap();
        let err = crate::sources::Source::fetch_metadata(&mut source)
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("Odbc metadata requires at least one query"),
            "{}",
            err
        );
    }

    #[test]
    fn replace_invalid_encoding_url_options_are_connector_only() {
        let conn = "odbc://example.com/db?driver=PostgreSQL&replace_invalid_utf16=true&replace_invalid_utf8=true&max_connections=3&login_timeout_secs=5&query_timeout_secs=30";
        assert_eq!(
            odbc_conn_string(conn).unwrap(),
            "Driver=PostgreSQL;Server=example.com;Database=db;"
        );

        let source = OdbcSource::with_options(conn, 1, OdbcOptions::default()).unwrap();
        assert!(source.state.replace_invalid_utf16);
        assert!(source.state.replace_invalid_utf8);
        assert_eq!(source.state.connection_limiter.max_connections(), 3);
        assert_eq!(source.state.execution_options.login_timeout_secs, Some(5));
        assert_eq!(source.state.execution_options.query_timeout_secs, Some(30));
    }
}
