#![cfg(all(feature = "src_odbc", feature = "dst_arrow"))]

use std::sync::{Mutex, MutexGuard};

use arrow::{
    array::{
        Array, Decimal128Array, LargeBinaryArray, StringArray, Time64MicrosecondArray,
        TimestampMicrosecondArray,
    },
    util::display::array_value_to_string,
};
use chrono::NaiveDateTime;
use connectorx::{
    destinations::arrow::ArrowDestination,
    get_arrow::{get_arrow, new_record_batch_iter},
    partition::{partition, PartitionQuery},
    prelude::*,
    sources::odbc::{odbc_conn_string, OdbcSource},
    sql::CXQuery,
    transports::OdbcArrowTransport,
};

// Seed scripts/odbc_postgres.sql on a disposable instance and set ODBC_URL
// and ODBC_CONN. Opt in explicitly before running PostgreSQL-specific SQL.
mod test_db {
    pub(super) fn skip(reason: &str) {
        assert!(!super::use_postgres_testcontainer(), "{reason}");
        eprintln!("CONNECTORX_SKIP: {reason}");
    }

    pub(super) fn postgres_odbc_url() -> String {
        std::env::var("ODBC_URL").expect("set ODBC_URL for the seeded PostgreSQL tests")
    }

    pub(super) fn postgres_odbc_conn() -> String {
        std::env::var("ODBC_CONN").expect("set ODBC_CONN for the seeded PostgreSQL tests")
    }
}

static ODBC_MAX_STR_LEN_LOCK: Mutex<()> = Mutex::new(());

fn lock_odbc_env() -> MutexGuard<'static, ()> {
    ODBC_MAX_STR_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct EnvGuard {
    key: &'static str,
    previous: Option<String>,
}

impl EnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var(key).ok();
        std::env::set_var(key, value);
        Self { key, previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        if let Some(previous) = &self.previous {
            std::env::set_var(self.key, previous);
        } else {
            std::env::remove_var(self.key);
        }
    }
}

fn use_postgres_testcontainer() -> bool {
    std::env::var("CONNECTORX_ODBC_TESTCONTAINER").as_deref() == Ok("1")
}

fn odbc_conn() -> Option<String> {
    if use_postgres_testcontainer() {
        return Some(test_db::postgres_odbc_conn());
    }
    std::env::var("ODBC_CONN").ok()
}

fn odbc_url() -> Option<String> {
    if use_postgres_testcontainer() {
        return Some(test_db::postgres_odbc_url());
    }
    std::env::var("ODBC_URL").ok()
}

fn odbc_query() -> Option<CXQuery<String>> {
    if use_postgres_testcontainer() {
        return Some(CXQuery::naked(
            "select id, flag, name from cx_odbc_test order by id",
        ));
    }
    std::env::var("ODBC_TEST_QUERY").ok().map(CXQuery::naked)
}

fn odbc_partition_query() -> Option<(String, String)> {
    if use_postgres_testcontainer() {
        return Some((
            "select id, flag, name from cx_odbc_test".into(),
            "id".into(),
        ));
    }
    Some((
        std::env::var("ODBC_PARTITION_QUERY").ok()?,
        std::env::var("ODBC_PARTITION_COLUMN").ok()?,
    ))
}

fn assert_expected_rows(batches: &[arrow::record_batch::RecordBatch]) {
    if let Ok(expected) = std::env::var("ODBC_EXPECTED_ROWS") {
        let expected = expected.parse::<usize>().unwrap();
        let actual = batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(actual, expected);
    }
}

fn assert_postgres_testcontainer_rows(batches: &[arrow::record_batch::RecordBatch]) {
    if batches.iter().any(|batch| batch.num_columns() < 3) {
        test_db::skip(
            "skipping default PostgreSQL row assertion: query returned fewer than 3 columns",
        );
        return;
    }

    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0).as_ref(), row).unwrap(),
                array_value_to_string(batch.column(2).as_ref(), row).unwrap(),
            ));
        }
    }

    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "alpha".to_string()),
            ("2".to_string(), "beta".to_string())
        ]
    );
}

#[test]
fn test_odbc_url_to_odbc_conn_string_escapes_values() {
    let conn = odbc_conn_string(
        "odbc://user%3Bname:pa%3Dss%7Dword@example.com:1234/db%3Bname?driver=My%7DDriver&ApplicationIntent=ReadOnly%3BStrict&server_key=Hostname",
    )
    .unwrap();

    assert_eq!(
        conn,
        "Driver={My}}Driver};Hostname=example.com;Port=1234;Database={db;name};UID={user;name};PWD={pa=ss}}word};ApplicationIntent={ReadOnly;Strict};"
    );
}

#[test]
fn test_odbc_url_to_odbc_conn_string_supports_dsn() {
    let conn = odbc_conn_string("odbc://user:pass@example.com/db?dsn=Warehouse").unwrap();

    assert_eq!(
        conn,
        "DSN=Warehouse;Server=example.com;Database=db;UID=user;PWD=pass;"
    );
}

#[test]
fn test_odbc_url_to_odbc_conn_string_requires_driver_or_dsn() {
    assert!(odbc_conn_string("odbc://example.com/db").is_err());
}

#[test]
fn test_odbc_url_to_odbc_conn_string_rejects_invalid_keys() {
    assert!(odbc_conn_string("odbc://example.com/db?driver=PostgreSQL&Bad%3BKey=value").is_err());
    assert!(
        odbc_conn_string("odbc://example.com/db?driver=PostgreSQL&server_key=Host%3Dname").is_err()
    );
}

#[test]
fn test_odbc_url_to_odbc_conn_string_rejects_duplicate_params() {
    let err = odbc_conn_string("odbc://example.com/db?driver=PostgreSQL&Driver=BadDriver")
        .unwrap_err()
        .to_string();
    assert!(err.contains("duplicate ODBC URL query parameter"));
    assert!(err.contains("driver"));

    let err = odbc_conn_string("odbc://example.com/db?driver=PostgreSQL&dr%69ver=BadDriver")
        .unwrap_err()
        .to_string();
    assert!(err.contains("driver"));
}

#[test]
fn test_odbc_url_to_odbc_conn_string_keeps_raw_odbc_string() {
    let conn = "Driver={SQLite3};Database=/tmp/test.db;";
    assert_eq!(odbc_conn_string(conn).unwrap(), conn);
}

#[test]
fn test_odbc_url_to_odbc_conn_string_keeps_encoded_raw_odbc_string() {
    let conn = "odbc:///?odbc_connect=Driver%3D%7BSQLite3%7D%3BDatabase%3D%2Ftmp%2Ftest.db%3B";
    assert_eq!(
        odbc_conn_string(conn).unwrap(),
        "Driver={SQLite3};Database=/tmp/test.db;"
    );
}

#[test]
fn test_odbc_url_to_odbc_conn_string_rejects_invalid_encoded_raw_odbc_string() {
    let err = odbc_conn_string("odbc:///?odbc_connect=Server%3Dexample.com").unwrap_err();
    assert!(
        err.to_string()
            .contains("odbc_connect must contain a raw ODBC connection string"),
        "{}",
        err
    );
}

#[test]
fn test_parse_source_routes_raw_odbc_connection_string() {
    let source_conn = parse_source("Driver={SQLite3};Database=/tmp/test.db;", None).unwrap();
    assert!(matches!(
        source_conn.ty,
        connectorx::source_router::SourceType::Odbc
    ));
    assert_eq!(
        odbc_conn_string(source_conn.conn.as_str()).unwrap(),
        "Driver={SQLite3};Database=/tmp/test.db;"
    );
}

#[test]
fn test_odbc_arrow_route_with_raw_conn() {
    let _ = env_logger::builder().is_test(true).try_init();
    let _guard = lock_odbc_env();

    let (Some(conn), Some(query)) = (odbc_conn(), odbc_query()) else {
        test_db::skip("skipping ODBC integration test: ODBC_CONN and ODBC_TEST_QUERY are not set");
        return;
    };

    let queries = [query];
    let source = OdbcSource::new(&conn, 1).unwrap();
    let mut destination = ArrowDestination::new();
    let dispatcher =
        Dispatcher::<_, _, OdbcArrowTransport>::new(source, &mut destination, &queries, None);
    dispatcher.run().unwrap();

    let batches = destination.arrow().unwrap();
    assert!(!batches.is_empty());
    assert_expected_rows(&batches);
    if use_postgres_testcontainer() {
        assert_postgres_testcontainer_rows(&batches);
    }
}

#[test]
fn test_odbc_get_arrow_route() {
    let _ = env_logger::builder().is_test(true).try_init();
    let _guard = lock_odbc_env();

    let (Some(conn), Some(query)) = (odbc_url(), odbc_query()) else {
        test_db::skip("skipping ODBC get_arrow test: ODBC_URL and ODBC_TEST_QUERY are not set");
        return;
    };

    let source_conn = parse_source(&conn, None).unwrap();
    let destination = get_arrow(&source_conn, None, &[query], None).unwrap();
    let batches = destination.arrow().unwrap();
    assert!(!batches.is_empty());
    assert_expected_rows(&batches);
    if use_postgres_testcontainer() {
        assert_postgres_testcontainer_rows(&batches);
    }
}

fn postgres_pre_execution_queries() -> Vec<String> {
    vec![
        "create temp table cx_pre_execution_marker \
         (id integer not null, name varchar(16) not null)"
            .to_string(),
        "insert into cx_pre_execution_marker values (7, 'session')".to_string(),
    ]
}

#[test]
fn test_odbc_testcontainer_get_arrow_runs_pre_execution_queries() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC pre-execution get_arrow test: CONNECTORX_ODBC_TESTCONTAINER is not set",
        );
        return;
    }

    let conn = test_db::postgres_odbc_url();
    let source_conn = parse_source(&conn, None).unwrap();
    let pre_execution_queries = postgres_pre_execution_queries();
    let queries = [CXQuery::naked(
        "select id, name from cx_pre_execution_marker order by id",
    )];

    let destination =
        get_arrow(&source_conn, None, &queries, Some(&pre_execution_queries)).unwrap();
    let batches = destination.arrow().unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0).as_ref(), row).unwrap(),
                array_value_to_string(batch.column(1).as_ref(), row).unwrap(),
            ));
        }
    }

    assert_eq!(rows, vec![("7".to_string(), "session".to_string())]);
}

#[test]
fn test_odbc_partition_query() {
    let _ = env_logger::builder().is_test(true).try_init();
    let _guard = lock_odbc_env();

    let (Some(conn), Some((query, column))) = (odbc_url(), odbc_partition_query()) else {
        test_db::skip(
            "skipping ODBC partition test: ODBC_URL, ODBC_PARTITION_QUERY, and ODBC_PARTITION_COLUMN are not set"
        );
        return;
    };

    let source_conn = parse_source(&conn, None).unwrap();
    let part = PartitionQuery::new(&query, &column, None, None, 2);
    let queries = partition(&part, &source_conn).unwrap();
    assert_eq!(queries.len(), 2);
}

#[test]
fn test_odbc_testcontainer_edge_types() {
    let _ = env_logger::builder().is_test(true).try_init();
    let _guard = lock_odbc_env();

    if !use_postgres_testcontainer() {
        test_db::skip("skipping ODBC edge type test: CONNECTORX_ODBC_TESTCONTAINER is not set");
        return;
    }

    let conn = test_db::postgres_odbc_url();
    let queries = [CXQuery::naked(
        "select amount, created_at, event_time, payload, wide_text, nullable_text, long_text \
         from cx_odbc_edge order by id",
    )];
    // psqlODBC 18 may report a 2 GiB maximum for BYTEA. Bounded mode must
    // reject that row before binding. Explicit piecewise mode must read it.
    let bounded = parse_source(&conn, None).unwrap();
    let piecewise = parse_source(&format!("{conn}&lob_strategy=piecewise"), None).unwrap();
    let destination = get_arrow(&piecewise, None, &queries, None).unwrap();
    let mut batches = destination.arrow().unwrap();
    match get_arrow(&bounded, None, &queries, None) {
        Ok(result) => assert_eq!(result.arrow().unwrap(), batches),
        Err(error) => {
            let message = error.to_string();
            assert!(message.contains("payload") && message.contains("67108864-byte batch limit"));
        }
    }
    let mut stream = new_record_batch_iter(&piecewise, None, &queries, 2, None).unwrap();
    assert_eq!(stream.next_batch().unwrap().unwrap(), batches[0]);
    assert!(stream.next_batch().is_none());
    assert_eq!(batches.len(), 1);
    let batch = batches.pop().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 7);

    let amount = batch
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    // Column is numeric(18,4): scale=4 is now preserved, so raw i128 values use
    // scale=4 rather than the old global DEFAULT_ARROW_DECIMAL_SCALE=10.
    assert_eq!(amount.value(0), 1_234_567); // 123.4567 * 10^4
    assert_eq!(amount.value(1), -90_001); // -9.0001 * 10^4
    assert_eq!(
        batch.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Decimal128(18, 4)
    );

    let created_at = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let expected_ts =
        NaiveDateTime::parse_from_str("2024-01-01 12:34:56.123456", "%Y-%m-%d %H:%M:%S%.f")
            .unwrap()
            .and_utc()
            .timestamp_micros();
    assert_eq!(created_at.value(0), expected_ts);

    let event_time = batch
        .column(2)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .unwrap();
    assert_eq!(event_time.value(0), 47_655_123_456);
    assert_eq!(event_time.value(1), 1_000_001);

    let payload = batch
        .column(3)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(payload.eq(&LargeBinaryArray::from(vec![
        Some(&[0x00_u8, 0x01, 0x02, 0xff][..]),
        Some(&b"hello"[..]),
    ])));

    assert_eq!(
        batch.schema().field(4).data_type(),
        &arrow::datatypes::DataType::Utf8
    );
    let wide_text = batch
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(wide_text.value(0), "Grüße 東京");

    assert_eq!(
        batch.schema().field(5).data_type(),
        &arrow::datatypes::DataType::Utf8
    );
    let nullable_text = batch
        .column(5)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(nullable_text.is_null(0));
    assert_eq!(nullable_text.value(1), "present");

    assert_eq!(
        batch.schema().field(6).data_type(),
        &arrow::datatypes::DataType::Utf8
    );
    let long_text = batch
        .column(6)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(long_text.value(0).len(), 64);
}

#[test]
fn test_odbc_testcontainer_uses_metadata_for_long_text_buffer() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC per-column buffer test: CONNECTORX_ODBC_TESTCONTAINER is not set",
        );
        return;
    }

    let _guard = lock_odbc_env();
    let conn = test_db::postgres_odbc_url();
    let _env_guard = EnvGuard::set("ODBC_MAX_STR_LEN", "4");

    let source_conn = parse_source(&conn, None).unwrap();
    let destination = get_arrow(
        &source_conn,
        None,
        &[CXQuery::naked(
            "select nullable_text from cx_odbc_edge where id = 1",
        )],
        None,
    )
    .unwrap();
    let mut batches = destination.arrow().unwrap();
    let batch = batches.pop().unwrap();
    let nullable_text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(nullable_text.is_null(0));

    let source_conn = parse_source(&conn, None).unwrap();
    let destination = get_arrow(
        &source_conn,
        None,
        &[CXQuery::naked(
            "select long_text from cx_odbc_edge where id = 1",
        )],
        None,
    )
    .unwrap();
    let mut batches = destination.arrow().unwrap();
    let batch = batches.pop().unwrap();
    let long_text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(long_text.value(0).len(), 64);
}

#[test]
fn test_odbc_testcontainer_streaming_uses_metadata_for_long_text_buffer() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC streaming per-column buffer test: CONNECTORX_ODBC_TESTCONTAINER is not set"
        );
        return;
    }

    let _guard = lock_odbc_env();
    let conn = test_db::postgres_odbc_conn();
    let _env_guard = EnvGuard::set("ODBC_MAX_STR_LEN", "4");

    let queries = [CXQuery::naked(
        "select long_text from cx_odbc_edge where id = 1",
    )];
    let source = OdbcSource::new(&conn, 1).unwrap();
    let mut destination = ArrowDestination::new();
    let dispatcher =
        Dispatcher::<_, _, OdbcArrowTransport>::new(source, &mut destination, &queries, None);
    dispatcher.run().unwrap();

    let mut batches = destination.arrow().unwrap();
    let batch = batches.pop().unwrap();
    let long_text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(long_text.value(0), "x".repeat(64));
}

#[test]
fn test_odbc_testcontainer_arrow_stream_route() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC arrow_stream route test: CONNECTORX_ODBC_TESTCONTAINER is not set",
        );
        return;
    }

    let conn = test_db::postgres_odbc_url();
    let source_conn = parse_source(&conn, None).unwrap();
    let queries = [CXQuery::naked(
        "select id, name from cx_odbc_test order by id",
    )];
    let mut iter = new_record_batch_iter(&source_conn, None, &queries, 1, None).unwrap();
    let (schema_batch, names) = iter.get_schema();
    assert_eq!(schema_batch.num_columns(), 2);
    assert_eq!(names, &["id".to_string(), "name".to_string()]);

    iter.prepare();
    let mut rows = Vec::new();
    while let Some(batch) = iter.next_batch().transpose().unwrap() {
        assert!(batch.num_rows() <= 1);
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0).as_ref(), row).unwrap(),
                array_value_to_string(batch.column(1).as_ref(), row).unwrap(),
            ));
        }
    }

    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "alpha".to_string()),
            ("2".to_string(), "beta".to_string())
        ]
    );
}

#[test]
fn test_odbc_testcontainer_piecewise_lob_arrow_table() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC piecewise LOB table test: CONNECTORX_ODBC_TESTCONTAINER is not set",
        );
        return;
    }

    let _guard = lock_odbc_env();
    let _max_len_guard = EnvGuard::set("ODBC_MAX_STR_LEN", "4");
    let _lob_guard = EnvGuard::set("ODBC_LOB_STRATEGY", "piecewise");
    let conn = test_db::postgres_odbc_url();
    let source_conn = parse_source(&conn, None).unwrap();
    let destination = get_arrow(
        &source_conn,
        None,
        &[CXQuery::naked(
            "select long_text, payload from cx_odbc_lob order by id",
        )],
        None,
    )
    .unwrap();

    let mut batches = destination.arrow().unwrap();
    assert_eq!(batches.len(), 1);
    let batch = batches.pop().unwrap();
    assert_eq!(batch.num_rows(), 2);

    let long_text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(long_text.value(0), "lob-text-".repeat(32));
    assert!(long_text.is_null(1));

    let payload = batch
        .column(1)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert_eq!(payload.value(0), vec![0xab_u8; 128].as_slice());
    assert!(payload.is_null(1));
}

#[test]
fn test_odbc_testcontainer_piecewise_lob_arrow_stream() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC piecewise LOB stream test: CONNECTORX_ODBC_TESTCONTAINER is not set",
        );
        return;
    }

    let _guard = lock_odbc_env();
    let _max_len_guard = EnvGuard::set("ODBC_MAX_STR_LEN", "4");
    let _lob_guard = EnvGuard::set("ODBC_LOB_STRATEGY", "piecewise");
    let conn = test_db::postgres_odbc_url();
    let source_conn = parse_source(&conn, None).unwrap();
    let queries = [CXQuery::naked(
        "select long_text, payload from cx_odbc_lob order by id",
    )];
    let mut iter = new_record_batch_iter(&source_conn, None, &queries, 1, None).unwrap();

    let mut seen_rows = 0;
    iter.prepare();
    while let Some(batch) = iter.next_batch().transpose().unwrap() {
        assert!(batch.num_rows() <= 1);
        if seen_rows == 0 {
            let long_text = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let payload = batch
                .column(1)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            assert_eq!(long_text.value(0), "lob-text-".repeat(32));
            assert_eq!(payload.value(0), vec![0xab_u8; 128].as_slice());
        } else {
            assert!(batch.column(0).is_null(0));
            assert!(batch.column(1).is_null(0));
        }
        seen_rows += batch.num_rows();
    }

    assert_eq!(seen_rows, 2);
}

#[test]
fn test_odbc_testcontainer_arrow_stream_runs_pre_execution_queries() {
    let _ = env_logger::builder().is_test(true).try_init();

    if !use_postgres_testcontainer() {
        test_db::skip(
            "skipping ODBC pre-execution arrow_stream test: CONNECTORX_ODBC_TESTCONTAINER is not set"
        );
        return;
    }

    let conn = test_db::postgres_odbc_url();
    let source_conn = parse_source(&conn, None).unwrap();
    let pre_execution_queries = postgres_pre_execution_queries();
    let queries = [CXQuery::naked(
        "select id, name from cx_pre_execution_marker order by id",
    )];
    let mut iter = new_record_batch_iter(
        &source_conn,
        None,
        &queries,
        1,
        Some(&pre_execution_queries),
    )
    .unwrap();

    let (schema_batch, names) = iter.get_schema();
    assert_eq!(schema_batch.num_columns(), 2);
    assert_eq!(names, &["id".to_string(), "name".to_string()]);

    iter.prepare();
    let mut rows = Vec::new();
    while let Some(batch) = iter.next_batch().transpose().unwrap() {
        assert!(batch.num_rows() <= 1);
        for row in 0..batch.num_rows() {
            rows.push((
                array_value_to_string(batch.column(0).as_ref(), row).unwrap(),
                array_value_to_string(batch.column(1).as_ref(), row).unwrap(),
            ));
        }
    }

    assert_eq!(rows, vec![("7".to_string(), "session".to_string())]);
}

#[test]
fn missing_driver_fails_before_first_batch() {
    let conn = parse_source(
        "odbc:///?driver=ConnectorX-Nonexistent-Fixture-Driver",
        None,
    )
    .unwrap();
    assert!(new_record_batch_iter(&conn, None, &[], 1, None).is_err());
    let queries = [CXQuery::naked("SELECT 1")];
    assert!(get_arrow(&conn, None, &queries, None).is_err());
    assert!(new_record_batch_iter(&conn, None, &queries, 1, None).is_err());
}

#[test]
fn test_odbc_wide_decimal_table_and_stream() {
    if !use_postgres_testcontainer() {
        test_db::skip("wide decimal needs the seeded postgres fixture");
        return;
    }
    let conn = parse_source(&test_db::postgres_odbc_url(), None).unwrap();
    let queries = [CXQuery::naked(
        "select cast(99999999999999999999999999999999999999 as decimal(38,0)) as amount, \
         TIME '03:04:05.123456' as clock_value",
    )];
    let table = get_arrow(&conn, None, &queries, None)
        .unwrap()
        .arrow()
        .unwrap();
    assert_eq!(table.len(), 1);
    let amount = table[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!((amount.precision(), amount.scale()), (38, 0));
    assert!(!amount.is_null(0));
    assert_eq!(amount.value(0), 99999999999999999999999999999999999999_i128);
    let clock = table[0]
        .column(1)
        .as_any()
        .downcast_ref::<Time64MicrosecondArray>()
        .unwrap();
    assert_eq!(clock.value(0), 11_045_123_456);
    // The public row dispatcher must preserve the same exact mantissa as
    // the direct columnar path, even beyond the range of rust_decimal.
    let source = OdbcSource::new(conn.conn.as_str(), 1).unwrap();
    let mut destination = ArrowDestination::new();
    Dispatcher::<_, _, OdbcArrowTransport>::new(source, &mut destination, &queries, None)
        .run()
        .unwrap();
    assert_eq!(destination.arrow().unwrap(), table);

    let mut stream =
        connectorx::get_arrow::new_record_batch_iter(&conn, None, &queries, 1, None).unwrap();
    stream.prepare();
    assert_eq!(stream.next_batch().unwrap().unwrap(), table[0]);
    assert!(stream.next_batch().is_none());
}

#[test]
fn odbc_row_dispatcher_and_arrow_reads_have_identical_schemas_and_rows() {
    if !use_postgres_testcontainer() {
        test_db::skip("comparing ODBC read paths needs the PostgreSQL fixture");
        return;
    }
    let conn = parse_source(&test_db::postgres_odbc_url(), None).unwrap();
    let queries = [CXQuery::naked(
        "select id, amount, created_at, event_time, wide_text, nullable_text \
         from cx_odbc_edge order by id",
    )];
    let mut destination = ArrowDestination::new();
    let source = OdbcSource::new(conn.conn.as_str(), 1).unwrap();
    Dispatcher::<_, _, OdbcArrowTransport>::new(source, &mut destination, &queries, None)
        .run()
        .unwrap();
    let expected = destination.arrow().unwrap();
    let table = get_arrow(&conn, None, &queries, None)
        .unwrap()
        .arrow()
        .unwrap();
    assert_eq!(table[0].schema(), expected[0].schema());
    assert_eq!(table, expected);
    let mut stream = new_record_batch_iter(&conn, None, &queries, 2, None).unwrap();
    assert_eq!(stream.next_batch().unwrap().unwrap(), expected[0]);
    assert!(stream.next_batch().is_none());
}

#[test]
fn test_odbc_live_stream_error_and_timeout_recovery() {
    if !use_postgres_testcontainer() {
        test_db::skip("stream recovery needs the PostgreSQL fixture");
        return;
    }
    let url = format!(
        "{}&query_timeout_secs=1&max_connections=1",
        test_db::postgres_odbc_url()
    );
    let conn = parse_source(&url, None).unwrap();
    let good = CXQuery::naked("select 1 as id");
    let broken = CXQuery::naked("select id from missing_fixture");
    let mut reader = new_record_batch_iter(&conn, None, &[good.clone(), broken], 1, None).unwrap();
    reader.prepare();
    loop {
        match reader.next_batch() {
            Some(Ok(_)) => continue,
            Some(Err(error)) => {
                assert!(error.to_string().contains("worker failed"));
                break;
            }
            None => panic!("producer failure appeared as EOF"),
        }
    }
    assert!(reader.next_batch().is_none());
    let start = std::time::Instant::now();
    let slow = [CXQuery::naked("select 1 as id from pg_sleep(8)")];
    assert!(new_record_batch_iter(&conn, None, &slow, 1, None).is_err());
    assert!((0.7..5.0).contains(&start.elapsed().as_secs_f64()));
    let mut reader = new_record_batch_iter(&conn, None, &[good], 1, None).unwrap();
    assert_eq!(reader.next_batch().unwrap().unwrap().num_rows(), 1);
}

#[test]
fn test_odbc_piecewise_large_rows_use_separate_batches() {
    if !use_postgres_testcontainer() {
        test_db::skip("LOB budget regression needs the PostgreSQL fixture");
        return;
    }
    let conn = parse_source(
        &format!("{}&lob_strategy=piecewise", test_db::postgres_odbc_url()),
        None,
    )
    .unwrap();
    let queries = [CXQuery::naked(
        "select n, decode(repeat('ab', n*1048576), 'hex') as payload from (values (20),(50)) t(n) order by n",
    )];
    let batches = get_arrow(&conn, None, &queries, None)
        .unwrap()
        .arrow()
        .unwrap();
    assert_eq!(batches.len(), 2);
    let mut reader = new_record_batch_iter(&conn, None, &queries, 2, None).unwrap();
    for (expected, batch) in [20, 50].into_iter().zip(batches) {
        assert_eq!(batch.num_rows(), 1);
        let data = batch
            .column(1)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap()
            .value(0);
        assert_eq!(data.len(), expected * 1048576);
        assert!(data.iter().all(|b| *b == 0xab));
        assert_eq!(reader.next_batch().unwrap().unwrap(), batch);
    }
    assert!(reader.next_batch().is_none());
    let huge = [CXQuery::naked(
        "select decode(repeat('ab', 65*1048576), 'hex') as payload",
    )];
    assert!(get_arrow(&conn, None, &huge, None).is_err());
    let mut reader = new_record_batch_iter(&conn, None, &huge, 2, None).unwrap();
    assert!(reader.next_batch().unwrap().is_err());
}

#[test]
fn test_odbc_partition_specific_widths() {
    if !use_postgres_testcontainer() {
        test_db::skip("partition widths need PostgreSQL");
        return;
    }
    let conn = parse_source(&test_db::postgres_odbc_url(), None).unwrap();
    let queries = [
        CXQuery::naked("select cast('a' as varchar(1)) as x"),
        CXQuery::naked("select cast('abcdefghijklmnop' as varchar(16)) as x"),
    ];
    let check = |batches: Vec<arrow::record_batch::RecordBatch>| {
        let mut values = batches
            .iter()
            .map(|b| {
                assert_eq!(b.num_rows(), 1);
                b.column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
            })
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, ["a", "abcdefghijklmnop"]);
    };
    check(
        get_arrow(&conn, None, &queries, None)
            .unwrap()
            .arrow()
            .unwrap(),
    );
    let mut reader = new_record_batch_iter(&conn, None, &queries, 2, None).unwrap();
    check(
        std::iter::from_fn(|| reader.next_batch())
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
    );
}

#[test]
fn test_odbc_unread_stream_does_not_block_another() {
    if !use_postgres_testcontainer() {
        test_db::skip("stream isolation needs PostgreSQL");
        return;
    }
    let url = test_db::postgres_odbc_url();
    let conn = parse_source(&url, None).unwrap();
    let queries = vec![CXQuery::naked("select generate_series(1, 1000) as x"); 2];
    let mut unread = new_record_batch_iter(&conn, None, &queries, 1, None).unwrap();
    unread.prepare();
    assert_eq!(unread.next_batch().unwrap().unwrap().num_rows(), 1);
    std::thread::sleep(std::time::Duration::from_millis(200));
    let (tx, rx) = std::sync::mpsc::channel();
    let other = std::thread::spawn(move || {
        let conn = parse_source(&url, None).unwrap();
        let queries = vec![CXQuery::naked("select 1 as x"); 2];
        let mut reader = new_record_batch_iter(&conn, None, &queries, 1, None).unwrap();
        reader.prepare();
        let count = std::iter::from_fn(|| reader.next_batch())
            .map(|batch| batch.unwrap().num_rows())
            .sum::<usize>();
        tx.send(count).unwrap();
    });
    let observed = rx.recv_timeout(std::time::Duration::from_secs(5));
    drop(unread);
    other.join().unwrap();
    assert_eq!(observed.unwrap(), 2);
}

#[test]
fn raw_odbc_connection_roundtrips_as_one_parameter() {
    let raw = "Driver={SQLite3};Database=a+b?#%2F;";
    let source = parse_source(raw, None).expect("route a raw ODBC connection");
    assert_eq!(source.conn.scheme(), "odbc");
    assert_eq!(source.conn.query_pairs().count(), 1);
    assert_eq!(source.conn.query_pairs().next().unwrap().1, raw);
}

#[test]
fn rejects_ambiguous_connection_identities_and_null_bytes() {
    for input in [
        "odbc:///?dsn=test&driver=other",
        "odbc:///?dsn=",
        "odbc:///?driver=%00",
        "odbc:///?dsn=one&odbc_connect=DSN%3Dtwo",
        "odbc://host/?driver=test&Server=other",
        "odbc://user@host/db?driver=test&uID=other",
        "odbc:///?dsn=one&key=bad%00value",
        "DSN=fixture;\0",
    ] {
        assert!(odbc_conn_string(input).is_err());
    }
}

#[test]
fn parameters_need_a_known_sql_dialect() {
    use connectorx::params::{bind_params, SqlParam};
    assert!(bind_params("SELECT ?", &[SqlParam::Int(42)], &SourceType::Odbc).is_err());
}

#[test]
fn each_odbc_query_runs_once_in_tables_and_streams() {
    if !use_postgres_testcontainer() {
        test_db::skip("execution counts need the seeded PostgreSQL fixture");
        return;
    }
    let source = parse_source(&test_db::postgres_odbc_url(), None).unwrap();
    let query = CXQuery::naked("select nextval('cx_odbc_execution') as n");
    let queries = [query.clone(), query];
    let counter = || {
        let batches = get_arrow(
            &source,
            None,
            &[CXQuery::naked("select last_value from cx_odbc_execution")],
            None,
        )
        .unwrap()
        .arrow()
        .unwrap();
        array_value_to_string(batches[0].column(0).as_ref(), 0)
            .unwrap()
            .parse::<i64>()
            .unwrap()
    };
    let before = counter();
    let table = get_arrow(&source, None, &queries, None)
        .unwrap()
        .arrow()
        .unwrap();
    assert_eq!(table.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    let mut stream = new_record_batch_iter(&source, None, &queries, 1, None).unwrap();
    let mut rows = 0;
    while let Some(batch) = stream.next_batch() {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 2);
    assert_eq!(counter() - before, 4);
}
