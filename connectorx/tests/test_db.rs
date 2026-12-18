// Shared by every integration test binary via `mod test_db;`. Each binary only
// uses the helpers for its own database, so the rest look unused per binary.
#![allow(dead_code, unused_imports)]

use std::{
    env, fs,
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    path::PathBuf,
    sync::{Once, OnceLock},
    thread,
    time::{Duration, Instant},
};

use testcontainers::{
    core::{CmdWaitFor, ExecCommand, IntoContainerPort, Mount, WaitFor},
    runners::SyncRunner,
    GenericImage, ImageExt,
};

static POSTGRES_URL_CACHE: OnceLock<Result<String, String>> = OnceLock::new();
static MYSQL_INIT: Once = Once::new();
static MSSQL_INIT: Once = Once::new();
static TRINO_INIT: Once = Once::new();
static CLICKHOUSE_INIT: Once = Once::new();
static ORACLE_INIT: Once = Once::new();

fn scripts_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../scripts")
}

fn wait_for_tcp_ready(host: &str, port: u16, timeout: Duration, label: &str) {
    let deadline = Instant::now() + timeout;
    let addr_str = format!("{host}:{port}");
    let addrs: Vec<SocketAddr> = addr_str
        .to_socket_addrs()
        .expect("resolve service address")
        .collect();

    loop {
        for addr in &addrs {
            if TcpStream::connect_timeout(addr, Duration::from_secs(2)).is_ok() {
                return;
            }
        }

        if Instant::now() >= deadline {
            panic!(
                "{label} is not reachable at {host}:{port} after {:?}",
                timeout
            );
        }

        thread::sleep(Duration::from_millis(500));
    }
}

#[cfg(feature = "src_postgres")]
pub fn postgres_url() -> String {
    if let Ok(url) = env::var("POSTGRES_URL") {
        return url;
    }

    let result = POSTGRES_URL_CACHE.get_or_init(|| {
        let sock = PathBuf::from("/var/run/docker.sock");
        if !sock.exists() {
            return Err(format!(
                "postgres testcontainer unavailable: docker socket not found at {}. Start Docker or set POSTGRES_URL explicitly.",
                sock.display()
            ));
        }

        let init_script = scripts_dir().join("postgres.sql");
        let image = GenericImage::new("pgvector/pgvector", "pg17")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stdout(
                "database system is ready to accept connections",
            ))
            .with_startup_timeout(Duration::from_secs(180))
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .with_env_var("POSTGRES_DB", "postgres")
            .with_mount(Mount::bind_mount(
                init_script.to_string_lossy().into_owned(),
                "/docker-entrypoint-initdb.d/postgres.sql".to_string(),
            ));

        let container = image
            .start()
            .map_err(|e| format!("start postgres testcontainer: {e}"))?;
        let host = container
            .get_host()
            .map_err(|e| format!("get postgres container host: {e}"))?
            .to_string();
        let port = container
            .get_host_port_ipv4(5432)
            .map_err(|e| format!("get postgres exposed port: {e}"))?;

        let url = format!("postgresql://postgres:postgres@{host}:{port}/postgres");
        env::set_var("POSTGRES_URL", &url);

        // Keep the container alive for the test process lifetime.
        std::mem::forget(container);
        Ok(url)
    });

    match result {
        Ok(url) => url.clone(),
        Err(msg) => panic!("{msg}", msg = msg),
    }
}

#[cfg(feature = "src_mysql")]
pub fn mysql_url() -> String {
    MYSQL_INIT.call_once(|| {
        if env::var("MYSQL_URL").is_ok() {
            return;
        }

        let init_script = scripts_dir().join("mysql.sql");
        let image = GenericImage::new("mysql", "8.0.25")
            .with_exposed_port(3306.tcp())
            .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
            .with_startup_timeout(Duration::from_secs(180))
            .with_cmd([
                "--character-set-server=utf8mb4",
                "--collation-server=utf8mb4_unicode_ci",
                "--skip-character-set-client-handshake",
                "--init-connect=SET NAMES utf8mb4",
            ])
            .with_env_var("MYSQL_ROOT_PASSWORD", "mysql")
            .with_env_var("MYSQL_DATABASE", "mysql")
            .with_env_var("LANG", "C.UTF-8")
            .with_mount(Mount::bind_mount(
                init_script.to_string_lossy().into_owned(),
                "/docker-entrypoint-initdb.d/mysql.sql".to_string(),
            ));

        let container = image.start().expect("start mysql testcontainer");
        let host = container
            .get_host()
            .expect("get mysql container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(3306)
            .expect("get mysql exposed port");

        wait_for_tcp_ready(&host, port, Duration::from_secs(180), "mysql");
        let mysql_host_for_url = if host.eq_ignore_ascii_case("localhost") {
            "127.0.0.1"
        } else {
            host.as_str()
        };

        env::set_var(
            "MYSQL_URL",
            format!("mysql://root:mysql@{mysql_host_for_url}:{port}/mysql"),
        );

        // Keep the container alive for the test process lifetime.
        std::mem::forget(container);
    });

    env::var("MYSQL_URL").expect("MYSQL_URL must be set")
}

#[cfg(feature = "src_mssql_common")]
pub fn mssql_url() -> String {
    MSSQL_INIT.call_once(|| {
        if env::var("MSSQL_URL").is_ok() {
            return;
        }

        let init_script = scripts_dir().join("mssql.sql");
        let patched_script = std::env::temp_dir().join("connectorx-mssql-test.sql");
        let script = fs::read_to_string(&init_script).expect("read mssql.sql");
        // sqlcmd requires CREATE FUNCTION at start of batch.
        fs::write(
            &patched_script,
            script
                .replace('\u{200B}', "")
                .replace("\nCREATE FUNCTION increment", "\nGO\n\nCREATE FUNCTION increment"),
        )
        .expect("write patched mssql sql");

        let image = GenericImage::new("mcr.microsoft.com/mssql/server", "2025-latest")
            .with_exposed_port(1433.tcp())
            .with_wait_for(WaitFor::seconds(60))
            .with_startup_timeout(Duration::from_secs(180))
            .with_env_var("ACCEPT_EULA", "Y")
            .with_env_var("SA_PASSWORD", "1Secure*Password1")
            .with_env_var("SQLSERVER_USER", "SA")
            .with_env_var("SQLSERVER_DBNAME", "tempdb")
            .with_mount(Mount::bind_mount(
                patched_script.to_string_lossy().into_owned(),
                "/tmp/mssql.sql".to_string(),
            ));

        let container = image.start().expect("start mssql testcontainer");
        let mut exec = container
            .exec(
                ExecCommand::new([
                    "bash",
                    "-c",
                    "/opt/mssql-tools*/bin/sqlcmd -S localhost -U \"$SQLSERVER_USER\" -P \"$SA_PASSWORD\" -d \"$SQLSERVER_DBNAME\" -C -b -i /tmp/mssql.sql",
                ])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .expect("exec mssql init script");
        let code = exec.exit_code().expect("read mssql init exit code").unwrap_or(-1);
        if code != 0 {
            let stdout =
                String::from_utf8(exec.stdout_to_vec().unwrap_or_default()).unwrap_or_default();
            let stderr =
                String::from_utf8(exec.stderr_to_vec().unwrap_or_default()).unwrap_or_default();
            panic!("mssql init failed: {}\n{}", stdout, stderr);
        }

        let host = container
            .get_host()
            .expect("get mssql container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(1433)
            .expect("get mssql exposed port");
        env::set_var(
            "MSSQL_URL",
            format!(
                "mssql://SA:1Secure%2APassword1@{host}:{port}/tempdb?trust_server_certificate=true"
            ),
        );

        std::mem::forget(container);
    });

    env::var("MSSQL_URL").expect("MSSQL_URL must be set")
}

#[cfg(feature = "src_clickhouse")]
pub fn clickhouse_url() -> String {
    CLICKHOUSE_INIT.call_once(|| {
        if env::var("CLICKHOUSE_URL").is_ok() {
            return;
        }

        let init_script = scripts_dir().join("clickhouse.sql");
        let image = GenericImage::new("clickhouse/clickhouse-server", "latest")
            .with_exposed_port(8123.tcp())
            .with_wait_for(WaitFor::seconds(30))
            .with_startup_timeout(Duration::from_secs(180))
            .with_env_var("CLICKHOUSE_USER", "default")
            .with_env_var("CLICKHOUSE_PASSWORD", "clickhouse")
            .with_mount(Mount::bind_mount(
                init_script.to_string_lossy().into_owned(),
                "/docker-entrypoint-initdb.d/clickhouse.sql".to_string(),
            ));

        let container = image.start().expect("start clickhouse testcontainer");
        let host = container
            .get_host()
            .expect("get clickhouse container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(8123)
            .expect("get clickhouse exposed port");

        env::set_var(
            "CLICKHOUSE_URL",
            format!("clickhouse://default:clickhouse@{host}:{port}/default"),
        );
        std::mem::forget(container);
    });

    env::var("CLICKHOUSE_URL").expect("CLICKHOUSE_URL must be set")
}

#[cfg(feature = "src_trino")]
fn run_trino_statement(base_url: &str, statement: &str) {
    let stmt = statement.trim();
    if stmt.is_empty() || stmt.to_uppercase().starts_with("DELETE FROM") {
        return;
    }

    let mut payload: serde_json::Value = ureq::post(&format!("{base_url}/v1/statement"))
        .header("X-Trino-User", "test")
        .header("X-Trino-Catalog", "test")
        .header("X-Trino-Schema", "test")
        .send(stmt)
        .expect("execute trino statement")
        .body_mut()
        .read_json()
        .expect("parse trino response");

    while let Some(next) = payload.get("nextUri").and_then(|v| v.as_str()) {
        payload = ureq::get(next)
            .header("X-Trino-User", "test")
            .header("X-Trino-Catalog", "test")
            .header("X-Trino-Schema", "test")
            .call()
            .expect("poll trino query")
            .body_mut()
            .read_json()
            .expect("parse trino poll response");
        if payload.get("error").is_some() {
            panic!("trino query failed: {}", payload);
        }
    }
}

#[cfg(feature = "src_trino")]
pub fn trino_url() -> String {
    TRINO_INIT.call_once(|| {
        if env::var("TRINO_URL").is_ok() {
            return;
        }

        let catalog_file = std::env::temp_dir().join("connectorx-trino-test.properties");
        fs::write(&catalog_file, "connector.name=memory\n").expect("write trino catalog");

        let image = GenericImage::new("trinodb/trino", "latest")
            .with_exposed_port(8080.tcp())
            .with_wait_for(WaitFor::message_on_stderr("SERVER STARTED"))
            .with_startup_timeout(Duration::from_secs(180))
            .with_mount(Mount::bind_mount(
                catalog_file.to_string_lossy().into_owned(),
                "/etc/trino/catalog/test.properties".to_string(),
            ));

        let container = image.start().expect("start trino testcontainer");
        let host = container
            .get_host()
            .expect("get trino container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(8080)
            .expect("get trino exposed port");
        let base_url = format!("http://{host}:{port}");
        let trino_conn = format!("trino://test@{host}:{port}/test");
        env::set_var("TRINO_URL", trino_conn);

        let init_script = scripts_dir().join("trino.sql");
        let script = fs::read_to_string(init_script).expect("read trino.sql");
        for stmt in script.split(';') {
            run_trino_statement(&base_url, stmt);
        }

        std::mem::forget(container);
    });

    env::var("TRINO_URL").expect("TRINO_URL must be set")
}

#[cfg(feature = "src_oracle")]
pub fn oracle_url() -> String {
    ORACLE_INIT.call_once(|| {
        if env::var("ORACLE_URL").is_ok() {
            return;
        }

        let init_script = fs::read_to_string(scripts_dir().join("oracle.sql")).expect("read oracle.sql");
        let cleaned_sql = init_script
            .lines()
            .filter(|line| !line.trim().to_uppercase().starts_with("DROP TABLE"))
            .collect::<Vec<_>>()
            .join("\n");

        let wrapped_sql = format!(
            "WHENEVER SQLERROR EXIT SQL.SQLCODE\n\
BEGIN EXECUTE IMMEDIATE 'DROP USER admin CASCADE'; EXCEPTION WHEN OTHERS THEN NULL; END;\n\
/\n\
CREATE USER admin IDENTIFIED BY admin;\n\
GRANT CONNECT, RESOURCE TO admin;\n\
ALTER USER admin QUOTA UNLIMITED ON USERS;\n\
CONNECT admin/admin@localhost:1521/FREEPDB1\n\
{cleaned_sql}\n\
EXIT;\n"
        );
        let script_path = std::env::temp_dir().join("connectorx-oracle-init.sql");
        fs::write(&script_path, wrapped_sql).expect("write oracle init script");

        let image = GenericImage::new("gvenzl/oracle-free", "latest")
            .with_exposed_port(1521.tcp())
            .with_wait_for(WaitFor::message_on_stdout("DATABASE IS READY TO USE"))
            .with_startup_timeout(Duration::from_secs(180))
            .with_env_var("ORACLE_PASSWORD", "oracle")
            .with_mount(Mount::bind_mount(
                script_path.to_string_lossy().into_owned(),
                "/tmp/oracle-init.sql".to_string(),
            ));

        let container = image.start().expect("start oracle testcontainer");

        let mut exec = container
            .exec(
                ExecCommand::new([
                    "bash",
                    "-lc",
                    "/opt/oracle/product/26ai/dbhomeFree/bin/sqlplus -s system/oracle@localhost:1521/FREEPDB1 @/tmp/oracle-init.sql",
                ])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .expect("exec oracle init script");
        let code = exec.exit_code().expect("read oracle init exit code").unwrap_or(-1);
        if code != 0 {
            let stdout =
                String::from_utf8(exec.stdout_to_vec().unwrap_or_default()).unwrap_or_default();
            let stderr =
                String::from_utf8(exec.stderr_to_vec().unwrap_or_default()).unwrap_or_default();
            panic!("oracle init failed: {}\n{}", stdout, stderr);
        }

        let host = container.get_host().expect("get oracle container host").to_string();
        let port = container.get_host_port_ipv4(1521).expect("get oracle exposed port");

        wait_for_tcp_ready(&host, port, Duration::from_secs(300), "oracle");

        env::set_var("ORACLE_URL", format!("oracle://admin:admin@{host}:{port}/FREEPDB1"));
        std::mem::forget(container);
    });

    env::var("ORACLE_URL").expect("ORACLE_URL must be set")
}

#[cfg(any(feature = "src_odbc", feature = "src_db2", feature = "src_sybase"))]
use odbc_api::{environment, ConnectionOptions};
#[cfg(feature = "src_odbc")]
static POSTGRES_ODBC_INIT: Once = Once::new();
#[cfg(feature = "src_db2")]
static DB2_ODBC_INIT: Once = Once::new();
#[cfg(feature = "src_sybase")]
static SYBASE_ODBC_INIT: Once = Once::new();
#[cfg(any(feature = "src_odbc", feature = "src_db2", feature = "src_sybase"))]
fn set_default_env(name: &str, value: &str) {
    if env::var(name).is_err() {
        env::set_var(name, value);
    }
}

#[cfg(any(feature = "src_odbc", feature = "src_db2", feature = "src_sybase"))]
fn escape_odbc_braced_value(value: &str) -> String {
    value.replace('}', "}}")
}

/// The IBM CLI driver treats braces around plain values (`Hostname={host}`) as
/// part of the value, so only brace values that need it, like `db2_conn_string`.
#[cfg(feature = "src_db2")]
fn db2_conn_value(value: &str) -> String {
    if value.is_empty()
        || value.trim() != value
        || value
            .bytes()
            .any(|byte| matches!(byte, b';' | b'{' | b'}' | b'=') || byte.is_ascii_whitespace())
    {
        format!("{{{}}}", escape_odbc_braced_value(value))
    } else {
        value.to_string()
    }
}

#[cfg(feature = "src_sybase")]
fn sybase_conn_with_utf8_charset(conn: &str) -> String {
    let lower = conn.to_ascii_lowercase();
    if lower.contains("charset=") || lower.contains("clientcharset=") {
        conn.to_string()
    } else if conn.ends_with(';') {
        format!("{conn}charset=UTF-8;")
    } else {
        format!("{conn};charset=UTF-8;")
    }
}

#[cfg(feature = "src_sybase")]
fn sybase_url_with_utf8_charset(url: &str) -> String {
    let lower = url.to_ascii_lowercase();
    if lower.contains("charset=") || lower.contains("clientcharset=") {
        url.to_string()
    } else if url.contains('?') {
        format!("{url}&charset=UTF-8")
    } else {
        format!("{url}?charset=UTF-8")
    }
}

#[cfg(any(feature = "src_db2", feature = "src_sybase"))]
fn shell_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

#[cfg(any(feature = "src_odbc", feature = "src_sybase"))]
fn wait_for_odbc_ready(conn: &str, timeout: Duration, label: &str) {
    wait_for_odbc_query(conn, "select 1", timeout, label);
}

#[cfg(any(feature = "src_odbc", feature = "src_db2", feature = "src_sybase"))]
fn wait_for_odbc_query(conn: &str, query: &str, timeout: Duration, label: &str) {
    let deadline = Instant::now() + timeout;

    loop {
        let last_error = match environment()
            .and_then(|env| env.connect_with_connection_string(conn, ConnectionOptions::default()))
            .and_then(|conn| conn.execute(query, (), Some(5)).map(|_| ()))
        {
            Ok(()) => return,
            Err(odbc_api::Error::Diagnostics { record, .. }) => {
                if Instant::now() >= deadline {
                    panic!(
                        "{label} readiness SQLSTATE {} native {}",
                        String::from_utf8_lossy(&record.state.0),
                        record.native_error
                    );
                }
                "driver returned diagnostics"
            }
            Err(_) => "connection or probe failed",
        };

        if Instant::now() >= deadline {
            panic!(
                "{label} did not accept ODBC connections within {:?}; last error: {}",
                timeout, last_error
            );
        }

        thread::sleep(Duration::from_millis(500));
    }
}

#[cfg(feature = "src_odbc")]
pub fn postgres_odbc_url() -> String {
    POSTGRES_ODBC_INIT.call_once(|| {
        set_default_env(
            "ODBC_TEST_QUERY",
            "select id, flag, name from cx_odbc_test order by id",
        );
        set_default_env(
            "ODBC_PARTITION_QUERY",
            "select id, flag, name from cx_odbc_test",
        );
        set_default_env("ODBC_PARTITION_COLUMN", "id");
        set_default_env("ODBC_EXPECTED_ROWS", "2");

        if env::var("ODBC_URL").is_ok() && env::var("ODBC_CONN").is_ok() {
            return;
        }

        let driver = env::var("ODBC_POSTGRES_DRIVER")
            .unwrap_or_else(|_| "PostgreSQL Unicode".to_string());
        let escaped_driver = escape_odbc_braced_value(&driver);
        let init_script = scripts_dir().join("odbc_postgres.sql");
        let image = GenericImage::new("postgres", "16")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stdout(
                "PostgreSQL init process complete; ready for start up.",
            ))
            .with_startup_timeout(Duration::from_secs(180))
            .with_env_var("POSTGRES_USER", "connectorx")
            .with_env_var("POSTGRES_PASSWORD", "connectorx")
            .with_env_var("POSTGRES_DB", "connectorx")
            .with_mount(Mount::bind_mount(
                init_script.to_string_lossy().into_owned(),
                "/docker-entrypoint-initdb.d/odbc_postgres.sql".to_string(),
            ));

        let container = image.start().expect("start postgres odbc testcontainer");
        let host = container
            .get_host()
            .expect("get postgres odbc container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(5432)
            .expect("get postgres odbc exposed port");

        wait_for_tcp_ready(&host, port, Duration::from_secs(180), "postgres odbc");
        let host_for_url = if host.eq_ignore_ascii_case("localhost") {
            "127.0.0.1"
        } else {
            host.as_str()
        };

        let odbc_conn = format!(
            "Driver={{{escaped_driver}}};Server={host_for_url};Port={port};Database=connectorx;UID=connectorx;PWD=connectorx;"
        );
        wait_for_odbc_ready(&odbc_conn, Duration::from_secs(180), "postgres odbc");
        env::set_var("ODBC_CONN", odbc_conn);
        env::set_var(
            "ODBC_URL",
            format!(
                "odbc://connectorx:connectorx@{host_for_url}:{port}/connectorx?driver={}",
                urlencoding::encode(&driver)
            ),
        );

        // Keep the container alive for the test process lifetime.
        std::mem::forget(container);
    });

    env::var("ODBC_URL").expect("ODBC_URL must be set")
}

#[cfg(feature = "src_odbc")]
pub fn postgres_odbc_conn() -> String {
    postgres_odbc_url();
    env::var("ODBC_CONN").expect("ODBC_CONN must be set")
}

#[cfg(any(feature = "src_db2", feature = "src_sybase"))]
// Run only against a freshly initialized testcontainer. The private child
// inherits the URL and raw connection set by test_db, never as arguments.
fn check_installed_wheel(backend: &str) {
    if let Some(python) = std::env::var_os("CONNECTORX_VENDOR_PYTHON") {
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../scripts/odbc_vendor_smoke.py");
        assert!(std::process::Command::new(python)
            .arg("-I")
            .arg(script)
            .arg(backend)
            .status()
            .expect("launch vendor wheel probe")
            .success());
    }
}

#[cfg(feature = "src_db2")]
pub fn db2_odbc_url() -> String {
    DB2_ODBC_INIT.call_once(|| {
        set_default_env(
            "DB2_TEST_QUERY",
            "select id, flag, name from cx_odbc_edge order by id",
        );
        set_default_env(
            "DB2_PARTITION_QUERY",
            "select id, flag, name from cx_odbc_edge",
        );
        set_default_env("DB2_PARTITION_COLUMN", "id");

        if env::var("DB2_URL").is_ok() && env::var("DB2_ODBC_CONN").is_ok() {
            return;
        }

        let image_name = env::var("DB2_TESTCONTAINER_IMAGE")
            .unwrap_or_else(|_| "icr.io/db2_community/db2".to_string());
        let image_tag = env::var("DB2_TESTCONTAINER_TAG").unwrap_or_else(|_| "latest".to_string());
        let password =
            env::var("DB2_TESTCONTAINER_PASSWORD").unwrap_or_else(|_| "password".to_string());
        let database = env::var("DB2_TESTCONTAINER_DATABASE").unwrap_or_else(|_| "testdb".to_string());
        let driver = env::var("DB2_ODBC_DRIVER")
            .unwrap_or_else(|_| "IBM DB2 ODBC DRIVER".to_string());
        let escaped_driver = escape_odbc_braced_value(&driver);
        let init_script = scripts_dir().join("odbc_db2.sql");

        let image = GenericImage::new(image_name, image_tag)
            .with_exposed_port(50000.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Setup has completed"))
            .with_startup_timeout(Duration::from_secs(900))
            .with_env_var("LICENSE", "accept")
            .with_env_var("DB2INST1_PASSWORD", password.as_str())
            .with_env_var("DBNAME", database.as_str())
            .with_env_var("BLU", "false")
            .with_env_var("ENABLE_ORACLE_COMPATIBILITY", "false")
            .with_env_var("UPDATEAVAIL", "NO")
            .with_env_var("TO_CREATE_SAMPLEDB", "false")
            .with_mount(Mount::bind_mount(
                init_script.to_string_lossy().into_owned(),
                "/tmp/odbc_db2.sql".to_string(),
            ))
            .with_privileged(true);

        let container = image.start().expect("start Db2 ODBC testcontainer");
        let host = container
            .get_host()
            .expect("get Db2 ODBC container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(50000)
            .expect("get Db2 ODBC exposed port");

        wait_for_tcp_ready(&host, port, Duration::from_secs(900), "Db2 ODBC");
        let host_for_url = if host.eq_ignore_ascii_case("localhost") {
            "127.0.0.1"
        } else {
            host.as_str()
        };

        let db2_init = format!(
            // Keep a command after `db2 -tvf` so bash does not exec it: the CLP
            // keys its connection on the parent process. Exit codes 1-3 are
            // warnings/no-rows; 4 and above are errors.
            "db2 connect to {} user db2inst1 using {} || exit 8; db2 -tvf /tmp/odbc_db2.sql; rc=$?; db2 terminate >/dev/null; [ $rc -lt 4 ]",
            shell_single_quote(&database),
            shell_single_quote(&password)
        );
        let init_cmd = format!("su - db2inst1 -c {}", shell_single_quote(&db2_init));
        let exec = container
            .exec(
                ExecCommand::new(["bash", "-lc", init_cmd.as_str()])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .expect("exec Db2 init script");
        let code = exec.exit_code().expect("read Db2 init exit code").unwrap_or(-1);
        assert_eq!(code, 0, "Db2 fixture initialization failed");

        let odbc_conn = format!(
            "Driver={{{escaped_driver}}};Hostname={};Port={port};Protocol=TCPIP;Database={};UID=db2inst1;PWD={};",
            db2_conn_value(host_for_url),
            db2_conn_value(&database),
            db2_conn_value(&password)
        );
        wait_for_odbc_query(
            &odbc_conn,
            "select 1 from sysibm.sysdummy1",
            Duration::from_secs(300),
            "Db2 ODBC",
        );
        env::set_var("DB2_ODBC_CONN", odbc_conn);
        env::set_var(
            "DB2_URL",
            format!(
                "db2://db2inst1:{}@{host_for_url}:{port}/{database}?driver={}",
                urlencoding::encode(&password),
                urlencoding::encode(&driver)
            ),
        );

        check_installed_wheel("db2");
        std::mem::forget(container);
    });

    env::var("DB2_URL").expect("DB2_URL must be set")
}

#[cfg(feature = "src_db2")]
pub fn db2_odbc_conn() -> String {
    db2_odbc_url();
    env::var("DB2_ODBC_CONN").expect("DB2_ODBC_CONN must be set")
}

#[cfg(feature = "src_sybase")]
pub fn sybase_odbc_url() -> String {
    SYBASE_ODBC_INIT.call_once(|| {
        set_default_env(
            "SYBASE_TEST_QUERY",
            "select id, flag, name from cx_odbc_edge order by id",
        );
        set_default_env(
            "SYBASE_PARTITION_QUERY",
            "select id, flag, name from cx_odbc_edge",
        );
        set_default_env("SYBASE_PARTITION_COLUMN", "id");

        if let (Ok(url), Ok(conn)) = (env::var("SYBASE_URL"), env::var("SYBASE_ODBC_CONN")) {
            env::set_var("SYBASE_URL", sybase_url_with_utf8_charset(&url));
            env::set_var("SYBASE_ODBC_CONN", sybase_conn_with_utf8_charset(&conn));
            return;
        }

        let image_name = env::var("SYBASE_TESTCONTAINER_IMAGE")
            .unwrap_or_else(|_| "datagrip/sybase".to_string());
        let image_tag = env::var("SYBASE_TESTCONTAINER_TAG").unwrap_or_else(|_| "16.0".to_string());
        let password =
            env::var("SYBASE_TESTCONTAINER_PASSWORD").unwrap_or_else(|_| "myPassword".to_string());
        let driver = env::var("SYBASE_ODBC_DRIVER").unwrap_or_else(|_| "FreeTDS".to_string());
        let escaped_driver = escape_odbc_braced_value(&driver);
        let init_script = scripts_dir().join("odbc_sybase.sql");

        let image = GenericImage::new(image_name, image_tag)
            .with_exposed_port(5000.tcp())
            .with_wait_for(WaitFor::seconds(1))
            .with_startup_timeout(Duration::from_secs(300))
            .with_env_var("SYBASE_PASSWORD", password.as_str())
            .with_env_var("SYBASE_SA_PASSWORD", password.as_str())
            .with_env_var("SA_PASSWORD", password.as_str());

        let container = image.start().expect("start Sybase ODBC testcontainer");
        let host = container
            .get_host()
            .expect("get Sybase ODBC container host")
            .to_string();
        let port = container
            .get_host_port_ipv4(5000)
            .expect("get Sybase ODBC exposed port");

        wait_for_tcp_ready(&host, port, Duration::from_secs(300), "Sybase ODBC");
        let host_for_url = if host.eq_ignore_ascii_case("localhost") {
            "127.0.0.1"
        } else {
            host.as_str()
        };

        let odbc_conn = format!(
            "Driver={{{escaped_driver}}};Server={{{}}};Port={port};TDS_Version=5.0;UID=sa;PWD={{{}}};Database=tempdb;charset=UTF-8;",
            escape_odbc_braced_value(host_for_url),
            escape_odbc_braced_value(&password)
        );
        wait_for_odbc_ready(&odbc_conn, Duration::from_secs(300), "Sybase ODBC");

        // The fixture has one standalone GO per batch. Send the UTF-8
        // batches on the same tempdb connection, without a second CLI or
        // a bind mount into the vendor image.
        let seed = fs::read_to_string(init_script).expect("read ASE fixture");
        let db = environment()
            .unwrap()
            .connect_with_connection_string(&odbc_conn, ConnectionOptions::default())
            .expect("open ASE fixture session");
        let mut sql = String::new();
        for (line, text) in seed.lines().enumerate() {
            if text.trim().eq_ignore_ascii_case("go") {
                db.execute(sql.trim(), (), Some(30))
                    .unwrap_or_else(|_| panic!("ASE fixture batch ending at line {} failed", line + 1));
                sql.clear();
            } else {
                sql.push_str(text);
                sql.push('\n');
            }
        }
        assert!(sql.trim().is_empty(), "unterminated ASE fixture batch");
        drop(db);

        env::set_var("SYBASE_ODBC_CONN", odbc_conn);
        env::set_var(
            "SYBASE_URL",
            format!(
                "sybase://sa:{}@{host_for_url}:{port}/tempdb?driver={}&tds_version=5.0&charset=UTF-8",
                urlencoding::encode(&password),
                urlencoding::encode(&driver)
            ),
        );

        check_installed_wheel("sybase");
        std::mem::forget(container);
    });

    env::var("SYBASE_URL").expect("SYBASE_URL must be set")
}

#[cfg(feature = "src_sybase")]
pub fn sybase_odbc_conn() -> String {
    sybase_odbc_url();
    env::var("SYBASE_ODBC_CONN").expect("SYBASE_ODBC_CONN must be set")
}

/// Optional local runs can skip. An explicitly requested fixture must execute.
pub fn skip(reason: &str) {
    eprintln!("CONNECTORX_SKIP: {reason}");
    let requested = [
        "CONNECTORX_FAIL_ON_SKIP",
        "CONNECTORX_ODBC_TESTCONTAINER",
        "CONNECTORX_DB2_TESTCONTAINER",
        "CONNECTORX_SYBASE_TESTCONTAINER",
    ];
    assert!(
        !requested.iter().any(|name| env::var_os(name).is_some()),
        "requested fixture did not run"
    );
}
