#![cfg(any(feature = "src_postgres", feature = "src_mysql"))]

mod test_db;

use connectorx::{
    sources::{Source, SourcePartition},
    sql::CXQuery,
};

// Creating this table twice fails. Each partition needs its own seeded session.
fn check_setup<S: Source>(mut source: S, size: usize) {
    let query = "SELECT x FROM cx_session_setup";
    source.set_queries(&vec![CXQuery::naked(query); size]);
    source.set_origin_query(Some(query.to_owned()));
    source.set_pre_execution_queries(Some(&[
        "CREATE TEMPORARY TABLE cx_session_setup (x INTEGER)".to_owned(),
        "INSERT INTO cx_session_setup VALUES (1)".to_owned(),
    ]));
    source.fetch_metadata().unwrap();
    assert_eq!(source.result_rows().unwrap(), Some(1));
    let partitions = source.partition().unwrap();
    assert_eq!(partitions.len(), size);
    for mut partition in partitions {
        partition.result_rows().unwrap();
        assert_eq!(partition.nrows(), 1);
    }
}

#[cfg(feature = "src_postgres")]
#[test]
fn postgres_once_per_session() {
    use connectorx::sources::postgres::{BinaryProtocol, PostgresSource};
    use postgres::NoTls;

    let url = test_db::postgres_url();
    for size in [1, 2] {
        let source =
            PostgresSource::<BinaryProtocol, NoTls>::new(url.parse().unwrap(), NoTls, size)
                .unwrap();
        check_setup(source, size);
    }
}

#[cfg(feature = "src_mysql")]
#[test]
fn mysql_once_per_session() {
    use connectorx::sources::mysql::{BinaryProtocol, MySQLSource};

    let url = test_db::mysql_url();
    for size in [1, 2] {
        let source = MySQLSource::<BinaryProtocol>::new(&url, size).unwrap();
        check_setup(source, size);
    }
}
