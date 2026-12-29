//! Connection strings, per-read options and statement execution.
use super::{rowset::Quiet, typesystem::Column, OdbcSourceError};
use crate::source_router::is_raw_conn_string;
use anyhow::{anyhow, bail};
use odbc_api::{
    environment,
    handles::{AsStatementRef, StatementConnection},
    parameter::Text,
    ColumnDescription, Connection, ConnectionOptions, Cursor, CursorImpl, ResultSetMetadata,
};
use std::{
    collections::HashSet,
    sync::{Arc, Condvar, Mutex, PoisonError},
};
use url::{Host, Url};
use urlencoding::decode;

type Pairs = Vec<(String, String)>;
pub(super) type OdbcCursor = CursorImpl<StatementConnection<Connection<'static>>>;

/// Query parameters that are for ConnectorX and are not passed to the driver.
const OPTIONS: [&str; 7] = [
    "cxprotocol",
    "fetch_size",
    "max_connections",
    "login_timeout_secs",
    "query_timeout_secs",
    "type_fallback_to_varchar",
    "replace_invalid_text",
];

fn is_option(key: &str) -> bool {
    OPTIONS
        .iter()
        .any(|option| key.eq_ignore_ascii_case(option))
}

fn get<'a>(pairs: &'a Pairs, key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
}

fn is_valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.trim() == key
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b' '))
}

fn query_pairs(url: &Url) -> anyhow::Result<Pairs> {
    // `Url::query_pairs` replaces invalid UTF-8 silently.
    decode(url.query().unwrap_or(""))?;
    let mut seen = HashSet::new();
    url.query_pairs()
        .map(|(key, value)| {
            if !is_valid_key(&key) || value.contains('\0') {
                bail!("invalid ODBC connection attribute");
            }
            let name = key.to_ascii_lowercase();
            if !seen.insert(name.clone()) {
                bail!("duplicate ODBC URL query parameter: {name}");
            }
            Ok((key.into_owned(), value.into_owned()))
        })
        .collect()
}

/// Convert an ODBC URL to a driver-manager connection string. The result can contain credentials.
pub fn odbc_conn_string(conn: &str) -> Result<String, OdbcSourceError> {
    if conn.contains('\0') {
        return Err(anyhow!("ODBC connection strings cannot contain NUL").into());
    }
    if is_raw_conn_string(conn) {
        return Ok(conn.to_string());
    }
    let url = Url::parse(conn)?;
    Ok(url_to_conn_string(&url, &query_pairs(&url)?)?)
}

fn url_to_conn_string(url: &Url, pairs: &Pairs) -> anyhow::Result<String> {
    if url.scheme().split('+').next() != Some("odbc") || url.fragment().is_some() {
        bail!("expected an ODBC URL without a fragment");
    }
    if let Some(raw) = get(pairs, "odbc_connect") {
        if !is_raw_conn_string(raw) {
            bail!("odbc_connect must start with Driver=, DSN=, FileDSN= or Database=");
        }
        if url.host().is_some()
            || !url.path().trim_matches('/').is_empty()
            || pairs
                .iter()
                .any(|(key, _)| !is_option(key) && !key.eq_ignore_ascii_case("odbc_connect"))
        {
            bail!("odbc_connect cannot be combined with other connection attributes");
        }
        return Ok(raw.to_string());
    }

    let identity = match (get(pairs, "driver"), get(pairs, "dsn")) {
        (Some(driver), None) => {
            // Already quoted as in a connection string, which would not match any driver.
            let quoted = driver.strip_prefix('{').and_then(|d| d.strip_suffix('}'));
            ("Driver", quoted.unwrap_or(driver))
        }
        (None, Some(dsn)) => ("DSN", dsn),
        _ => bail!("ODBC URLs require exactly one nonempty driver or dsn"),
    };
    if identity.1.trim().is_empty() {
        bail!("ODBC URLs require exactly one nonempty driver or dsn");
    }
    let server_key = get(pairs, "server_key").unwrap_or("Server");
    if !is_valid_key(server_key)
        || is_option(server_key)
        || [
            "driver",
            "dsn",
            "filedsn",
            "odbc_connect",
            "uid",
            "pwd",
            "database",
            "port",
            "server_key",
        ]
        .iter()
        .any(|key| server_key.eq_ignore_ascii_case(key))
    {
        bail!("invalid ODBC server key");
    }

    let mut conn = String::new();
    let mut seen = HashSet::new();
    let mut push = |key: &str, value: &str| {
        if value.contains('\0')
            || key.eq_ignore_ascii_case("filedsn")
            || !seen.insert(key.to_ascii_lowercase())
        {
            bail!("invalid or duplicate ODBC connection attribute");
        }
        let plain = !value.is_empty()
            && !value
                .contains(|c: char| matches!(c, ';' | '{' | '}' | '=') || c.is_ascii_whitespace());
        conn.push_str(key);
        conn.push('=');
        if plain {
            conn.push_str(value);
        } else {
            conn.push_str(&format!("{{{}}}", value.replace('}', "}}")));
        }
        conn.push(';');
        Ok(())
    };
    push(identity.0, identity.1)?;
    match url.host() {
        // Without the brackets of the URL syntax.
        Some(Host::Ipv6(ip)) => push(server_key, &ip.to_string())?,
        Some(host) => push(server_key, &decode(&host.to_string())?)?,
        None => {}
    }
    if let Some(port) = url.port() {
        push("Port", &port.to_string())?;
    }
    for (key, value) in [
        ("Database", url.path().strip_prefix('/').unwrap_or("")),
        ("UID", url.username()),
        ("PWD", url.password().unwrap_or("")),
    ] {
        if !value.is_empty() {
            push(key, &decode(value)?)?;
        }
    }
    for (key, value) in pairs {
        if !is_option(key)
            && !["driver", "dsn", "server_key"]
                .iter()
                .any(|k| key.eq_ignore_ascii_case(k))
        {
            push(key, value)?;
        }
    }
    Ok(conn)
}

/// Everything needed to run a query of one read.
pub(super) struct Connector {
    conn: String,
    pub fetch_size: usize,
    pub replace_invalid_text: bool,
    type_fallback_to_varchar: bool,
    login_timeout_secs: Option<u32>,
    query_timeout_secs: Option<usize>,
    pub limit: Option<Arc<Limit>>,
}

/// A cursor and the metadata from that same execution.
pub(super) struct Opened {
    pub cursor: Quiet<OdbcCursor>,
    pub columns: Vec<Column>,
}

impl Connector {
    pub fn new(conn: &str) -> Result<Self, OdbcSourceError> {
        let pairs = if is_raw_conn_string(conn) {
            vec![]
        } else {
            query_pairs(&Url::parse(conn)?)?
        };
        let number = |key: &str, max: usize| match get(&pairs, key).map(str::parse) {
            None => Ok(None),
            Some(Ok(n)) if (1..=max).contains(&n) => Ok(Some(n)),
            Some(_) => Err(anyhow!("{key} must be an integer from 1 to {max}")),
        };
        let flag = |key: &str| match get(&pairs, key) {
            None => Ok(false),
            Some(v) if v.eq_ignore_ascii_case("true") || v == "1" => Ok(true),
            Some(v) if v.eq_ignore_ascii_case("false") || v == "0" => Ok(false),
            Some(_) => Err(anyhow!("{key} must be true or false")),
        };
        Ok(Self {
            conn: odbc_conn_string(conn)?,
            fetch_size: number("fetch_size", 65_536)?.unwrap_or(1024),
            replace_invalid_text: flag("replace_invalid_text")?,
            type_fallback_to_varchar: flag("type_fallback_to_varchar")?,
            login_timeout_secs: number("login_timeout_secs", i32::MAX as usize)?.map(|n| n as u32),
            query_timeout_secs: number("query_timeout_secs", i32::MAX as usize)?,
            limit: number("max_connections", usize::MAX)?.map(|n| {
                Arc::new(Limit {
                    max: n,
                    used: Mutex::new(Ok(0)),
                    released: Condvar::new(),
                })
            }),
        })
    }

    /// Reserve a connection before opening a partition. A failed read wakes every waiter.
    pub fn acquire(&self) -> Result<Permit, OdbcSourceError> {
        if let Some(limit) = &self.limit {
            let used = limit.used.lock().unwrap_or_else(PoisonError::into_inner);
            let mut used = limit
                .released
                .wait_while(used, |used| matches!(used, Ok(n) if *n == limit.max))
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *used {
                Ok(count) => *count += 1,
                Err(reason) => return Err(anyhow!("{reason}").into()),
            }
        }
        Ok(Permit(self.limit.clone()))
    }

    pub fn open(&self, query: &str, pre_execution: &[String]) -> Result<Opened, OdbcSourceError> {
        let mut cursor = self.execute(query, pre_execution)?;
        let columns = self.describe(&mut cursor)?;
        Ok(Opened { cursor, columns })
    }

    /// Connect, run the pre-execution queries and then `query`.
    fn execute(
        &self,
        query: &str,
        pre_execution: &[String],
    ) -> Result<Quiet<OdbcCursor>, OdbcSourceError> {
        let connection = Quiet::new(environment()?.connect_with_connection_string(
            &self.conn,
            ConnectionOptions {
                login_timeout_sec: self.login_timeout_secs,
                ..Default::default()
            },
        )?);
        for (i, sql) in pre_execution.iter().enumerate() {
            connection
                .execute(sql, (), self.query_timeout_secs)
                .map_err(|e| anyhow!("pre_execution_query[{i}]: {}", OdbcSourceError::from(e)))?;
        }
        match connection
            .into_inner()
            .into_cursor(query, (), self.query_timeout_secs)
        {
            Ok(Some(cursor)) => Ok(Quiet::new(cursor)),
            Ok(None) => Err(OdbcSourceError::NoResultSet),
            Err(e) => {
                drop(Quiet::new(e.previous));
                Err(e.error.into())
            }
        }
    }

    fn describe(&self, cursor: &mut OdbcCursor) -> Result<Vec<Column>, OdbcSourceError> {
        let mut columns = vec![];
        for i in 1..=cursor.num_result_cols()? as u16 {
            let mut description = ColumnDescription::default();
            cursor.describe_col(i, &mut description)?;
            let name = description
                .name_to_string()
                .map_err(|_| anyhow!("the name of ODBC column {i} is not valid Unicode"))?;
            columns.push(Column::new(
                name,
                description.data_type,
                // Drivers that cannot tell have no unsigned types.
                cursor.column_is_unsigned(i).unwrap_or(false),
                self.type_fallback_to_varchar,
            )?);
        }
        Ok(columns)
    }

    /// Read `N` integers from the first row of `query`.
    ///
    /// This does not count towards `max_connections`: it would wait forever for a cursor that is
    /// open but not being read yet.
    pub fn integers<const N: usize>(
        &self,
        query: &str,
        pre_execution: &[String],
    ) -> Result<[Option<i64>; N], OdbcSourceError> {
        let mut cursor = self.execute(query, pre_execution)?;
        if cursor.next_row()?.is_none() {
            return Err(anyhow!("ODBC aggregate query returned no row").into());
        }
        let mut row = cursor.as_stmt_ref();
        let mut values = [None; N];
        let mut text = vec![];
        for (i, value) in values.iter_mut().enumerate() {
            if super::value::read::<Text>(&mut row, i as u16 + 1, &mut text)? {
                *value = Some(super::convert::parse_integer(&text).ok_or_else(|| {
                    anyhow!("ODBC count or partition bound is not an exact 64-bit integer")
                })?);
            }
        }
        Ok(values)
    }
}

/// Counting semaphore for one read. Once it fails, return the original diagnostic
/// to every waiter so that a racing partition cannot hide the cause of the failure.
pub(crate) struct Limit {
    pub max: usize,
    used: Mutex<Result<usize, String>>,
    released: Condvar,
}

impl Limit {
    pub fn cancel(&self, reason: impl std::fmt::Display) {
        let mut used = self.used.lock().unwrap_or_else(PoisonError::into_inner);
        if used.is_ok() {
            *used = Err(reason.to_string());
            self.released.notify_all();
        }
    }
}

pub(super) struct Permit(Option<Arc<Limit>>);

impl Permit {
    pub fn cancel(&self, reason: impl std::fmt::Display) {
        if let Some(limit) = &self.0 {
            limit.cancel(reason);
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(limit) = &self.0 {
            let mut used = limit.used.lock().unwrap_or_else(PoisonError::into_inner);
            if let Ok(count) = &mut *used {
                *count -= 1;
                limit.released.notify_one();
            }
        }
    }
}
