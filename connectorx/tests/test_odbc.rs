#![cfg(all(feature = "src_odbc", feature = "dst_arrow"))]

use connectorx::{
    params::{bind_params, SqlParam},
    prelude::*,
    sources::odbc::odbc_conn_string,
};

#[test]
fn urls_become_escaped_connection_strings() {
    for (url, expected) in [
        (
            "odbc://user%3Bname:pa%3Dss%7Dword@example.com:1234/db%3Bname?driver=My%7DDriver&ApplicationIntent=ReadOnly%3BStrict&server_key=Hostname",
            "Driver={My}}Driver};Hostname=example.com;Port=1234;Database={db;name};UID={user;name};PWD={pa=ss}}word};ApplicationIntent={ReadOnly;Strict};",
        ),
        (
            "odbc://user:pass@example.com/db?dsn=Warehouse",
            "DSN=Warehouse;Server=example.com;Database=db;UID=user;PWD=pass;",
        ),
        (
            "odbc://[::1]:5432/db?driver=X",
            "Driver=X;Server=::1;Port=5432;Database=db;",
        ),
        (
            "odbc:///?odbc_connect=Driver%3D%7BSQLite3%7D%3BDatabase%3D%2Ftmp%2Ftest.db%3B",
            "Driver={SQLite3};Database=/tmp/test.db;",
        ),
        ("DSN=a+b?#%2F;", "DSN=a+b?#%2F;"),
        ("odbc://./test?driver=X", "Driver=X;Server=.;Database=test;"),
        ("odbc:///..%2Frelative.db?driver=X", "Driver=X;Database=../relative.db;"),
        ("odbc:///?driver=X&Database=..%2Frelative.db", "Driver=X;Database=../relative.db;"),
        ("odbc:///?driver=X&Database=..", "Driver=X;Database=..;"),
        (
            "odbc:////tmp/test.db?driver=SQLite3",
            "Driver=SQLite3;Database=/tmp/test.db;",
        ),
        (
            "odbc:///?driver=%7BODBC+Driver+18+for+SQL+Server%7D",
            "Driver={ODBC Driver 18 for SQL Server};",
        ),
        (
            "odbc://tcp%3Ahost%2C1433/db?driver=X",
            "Driver=X;Server=tcp:host,1433;Database=db;",
        ),
    ] {
        assert_eq!(odbc_conn_string(url).unwrap(), expected);
        let parsed = parse_source(url, None).unwrap();
        assert_eq!(odbc_conn_string(parsed.conn.as_str()).unwrap(), expected);
    }
}

#[test]
fn ambiguous_or_unsafe_connections_are_rejected() {
    for url in [
        "odbc://example.com/db",
        "odbc:///?dsn=test&driver=other",
        "odbc:///?dsn=",
        "odbc://example.com/db?driver=X&Driver=Y",
        "odbc://example.com/db?driver=X&dr%69ver=Y",
        "odbc://host/?driver=test&Server=other",
        "odbc://host/?driver=X&server_key=Hostname&hostNAME=other",
        "odbc://host:1234/?driver=X&pORT=9876",
        "odbc://host/db?driver=X&database=other",
        "odbc://host/?driver=X&Extra=one&ex%74ra=two",
        "odbc://host/?driver=X&fetch_size=1&Fetch_size=2",
        "odbc://host/db%00?driver=X",
        "odbc://user@host/db?driver=test&uID=other",
        "odbc://host/db?driver=X&server_key=Host%3Dname",
        "odbc://host/db?driver=X&server_key=PWD&pwd=x",
        "odbc://host/db?driver=X&server_key=DSN",
        "odbc://host/db?dsn=X&server_key=dRiVeR",
        "odbc://host/db?dsn=X&server_key=PWD",
        "odbc://host/db?dsn=X&server_key=UID",
        "odbc:///?driver=%7B%7D",
        "odbc:///?driver=%7B%20%7D",
        "odbc://host/db?driver=X&Bad%3BKey=value",
        "odbc:///?driver=%00",
        "odbc:///?dsn=one&key=bad%00value",
        "odbc:///?dsn=%FF",
        "odbc:///?dsn=one&filedsn=two",
        "odbc:///?dsn=one&odbc_connect=DSN%3Dtwo",
        "odbc:///?odbc_connect=Server%3Dexample.com",
        "postgresql://host/?dsn=one",
        "DSN=fixture;\0",
    ] {
        assert!(odbc_conn_string(url).is_err(), "{url}");
    }
}

#[test]
fn raw_connection_strings_are_routed_unchanged() {
    let raw = "Driver={SQLite3};Database=a+b?#%2F;";
    let source = parse_source(raw, None).unwrap();
    assert!(matches!(source.ty, SourceType::Odbc));
    assert_eq!(odbc_conn_string(source.conn.as_str()).unwrap(), raw);
}

#[test]
fn parameters_need_a_known_sql_dialect() {
    assert!(bind_params("SELECT ?", &[SqlParam::Int(42)], &SourceType::Odbc).is_err());
}
