import sys
import urllib.parse

import pytest

import connectorx as cx
from connectorx import ConnectionUrl, rewrite_conn


def test_connection_url_builds_generic_odbc_driver_url() -> None:
    conn = ConnectionUrl(
        backend="odbc",
        driver="ODBC Driver 18 for SQL Server",
        username="user",
        password="pa;ss}",
        server="db.example.com",
        port=1433,
        database="warehouse",
        database_options={"ApplicationIntent": "ReadOnly", "server_key": "Hostname"},
    )

    parsed = urllib.parse.urlparse(conn)
    query = urllib.parse.parse_qs(parsed.query)

    assert parsed.scheme == "odbc"
    assert parsed.username == "user"
    assert urllib.parse.unquote(parsed.password or "") == "pa;ss}"
    assert parsed.hostname == "db.example.com"
    assert parsed.port == 1433
    assert parsed.path == "/warehouse"
    assert query["driver"] == ["ODBC Driver 18 for SQL Server"]
    assert query["ApplicationIntent"] == ["ReadOnly"]
    assert query["server_key"] == ["Hostname"]


def test_connection_url_builds_generic_odbc_dsn_url() -> None:
    conn = ConnectionUrl(
        backend="odbc",
        dsn="Warehouse DSN",
        username="user",
        password="secret}",
        database_options={"Trace": "No"},
    )

    parsed = urllib.parse.urlparse(conn)
    query = urllib.parse.parse_qs(parsed.query)

    assert parsed.scheme == "odbc"
    assert parsed.netloc == ""
    assert parsed.path == "/"
    assert query["dsn"] == ["Warehouse DSN"]
    assert query["UID"] == ["user"]
    assert query["PWD"] == ["secret}"]
    assert query["Trace"] == ["No"]


def test_connection_url_rejects_ambiguous_generic_odbc_identity() -> None:
    with pytest.raises(ValueError, match="exactly one of driver or dsn"):
        ConnectionUrl(backend="odbc")

    with pytest.raises(ValueError, match="exactly one of driver or dsn"):
        ConnectionUrl(backend="odbc", driver="PostgreSQL Unicode", dsn="Warehouse")


def test_raw_odbc_connection_string_keeps_binary_protocol() -> None:
    conn, protocol = rewrite_conn("Driver={SQLite3};Database=/tmp/example.db;")

    assert conn == "Driver={SQLite3};Database=/tmp/example.db;"
    assert protocol == "binary"


def test_rewrite_conn_keeps_none_backward_compatibility() -> None:
    conn, protocol = rewrite_conn(None)

    assert conn is None
    assert protocol == "binary"


@pytest.mark.parametrize(
    "conn",
    [
        "odbc://user:password@server:1433/database?driver=ODBC%20Driver",
        "Driver={SQLite3};Database=/tmp/example.db;",
        ConnectionUrl(
            backend="odbc",
            dsn="Warehouse DSN",
            username="user",
            password="secret",
        ),
    ],
)
def test_odbc_default_pandas_uses_arrow_path(monkeypatch, conn) -> None:
    pa = pytest.importorskip("pyarrow")
    calls = []

    def fake_read_sql(conn, return_type, **kwargs):
        calls.append((conn, return_type, kwargs))
        return "arrow-result"

    monkeypatch.setattr(cx, "_read_sql", fake_read_sql)
    monkeypatch.setattr(cx, "reconstruct_arrow", lambda result: pa.table({"id": [7], "x": ["a"]}))

    df = cx.read_sql(conn, "select 1;", index_col="id")

    assert df.index.tolist() == [7]
    assert df["x"].tolist() == ["a"]
    assert calls == [
        (
            str(conn),
            "arrow",
            {
                "queries": ["select 1"],
                "protocol": "binary",
                "partition_query": None,
                "pre_execution_queries": None,
                "source_options": None,
            },
        )
    ]


def test_non_odbc_default_pandas_keeps_pandas_transport(monkeypatch) -> None:
    calls = []
    frame = object()

    def fake_read_sql(conn, return_type, **kwargs):
        calls.append((conn, return_type, kwargs))
        return "pandas-result"

    monkeypatch.setattr(cx, "try_import_module", lambda name: object())
    monkeypatch.setattr(cx, "_read_sql", fake_read_sql)
    monkeypatch.setattr(cx, "reconstruct_pandas", lambda result: frame)

    df = cx.read_sql("postgresql://user:password@server:5432/database", "select 1;")

    assert df is frame
    assert calls == [
        (
            "postgresql://user:password@server:5432/database",
            "pandas",
            {
                "queries": ["select 1"],
                "protocol": "binary",
                "partition_query": None,
                "pre_execution_queries": None,
                "source_options": None,
            },
        )
    ]


def test_odbc_arrow_stream_stays_explicit(monkeypatch) -> None:
    calls = []
    record_batch_reader = object()

    def fake_read_sql(conn, return_type, **kwargs):
        calls.append((conn, return_type, kwargs))
        return "stream-result"

    monkeypatch.setattr(cx, "_read_sql", fake_read_sql)
    monkeypatch.setattr(cx, "reconstruct_arrow_rb", lambda result: record_batch_reader)

    result = cx.read_sql(
        "odbc:///?dsn=fixture",
        "select 1;",
        return_type="arrow_stream",
        batch_size=123,
    )

    assert result is record_batch_reader
    assert calls == [
        (
            "odbc:///?dsn=fixture",
            "arrow_stream",
            {
                "queries": ["select 1"],
                "protocol": "binary",
                "partition_query": None,
                "pre_execution_queries": None,
                "source_options": None,
                "batch_size": 123,
            },
        )
    ]


@pytest.mark.parametrize(
    ("server", "netloc"),
    [
        ("::1", "[::1]:5432"),
        ("[::1]", "[::1]:5432"),
        ("db.example", "db.example:5432"),
        ("fe80::1%eth0", "fe80%3A%3A1%25eth0:5432"),
        ("tcp:db.example,1433", "tcp%3Adb.example%2C1433:5432"),
    ],
)
def test_connection_url_odbc_server_forms(server, netloc) -> None:
    conn = ConnectionUrl(backend="odbc", driver="X", server=server, port=5432)
    assert urllib.parse.urlparse(conn).netloc == netloc


def test_odbc_pandas_dtypes_do_not_depend_on_the_data(monkeypatch) -> None:
    pa = pytest.importorskip("pyarrow")

    schema = pa.schema(
        [("i", pa.int64()), ("u", pa.uint64()), ("b", pa.bool_()), ("i", pa.string())]
    )
    for rows in ([[1], [2**64 - 1], [True], ["x"]], [[None]] * 4, [[]] * 4):
        table = pa.Table.from_arrays(
            [pa.array(v, type=f.type) for v, f in zip(rows, schema)], schema=schema
        )
        monkeypatch.setattr(cx, "_read_sql", lambda *args, **kwargs: object())
        monkeypatch.setattr(cx, "reconstruct_arrow", lambda result: table)
        frame = cx.read_sql("odbc:///?dsn=fixture", "select 1")
        assert list(frame.columns) == ["i", "u", "b", "i"]
        assert [str(t) for t in frame.dtypes][:3] == ["Int64", "UInt64", "boolean"]
        if rows[0] == [1]:
            assert frame.iloc[0].tolist() == [1, 2**64 - 1, True, "x"]


def test_read_sql_without_a_connection_is_not_odbc(monkeypatch) -> None:
    def fake_read_sql(conn, *args, **kwargs):
        raise InterruptedError

    monkeypatch.setattr(cx, "_read_sql", fake_read_sql)
    with pytest.raises(InterruptedError):
        cx.read_sql(None, "SELECT 1")


@pytest.mark.parametrize("kind", ["pandas", "arrow", "arrow_stream", "polars"])
def test_odbc_needs_pyarrow_before_running_the_query(monkeypatch, kind) -> None:
    if kind == "polars":
        # These versions accept a capsule but keep only its first batch.
        monkeypatch.setattr(pytest.importorskip("polars"), "__version__", "1.9.0")
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    monkeypatch.setattr(cx, "_read_sql", lambda *args, **kwargs: pytest.fail("ran"))
    with pytest.raises(ModuleNotFoundError, match="pyarrow"):
        cx.read_sql("odbc:///?dsn=fixture", "select 1", return_type=kind)


@pytest.mark.parametrize("dtype", ["int64", "uint64"])
def test_connection_url_preserves_large_nullable_integers(monkeypatch, dtype):
    import pandas as pd
    import pyarrow as pa

    value = 2**53 + 1 if dtype == "int64" else 2**64 - 1
    table = pa.table({"id": pa.array([value, None], type=pa.type_for_alias(dtype))})
    monkeypatch.setattr(cx, "_read_sql", lambda *args, **kwargs: object())
    monkeypatch.setattr(cx, "reconstruct_arrow", lambda result: table)
    frame = cx.read_sql("odbc:///?dsn=fixture", "select id from fixture")
    assert int(frame["id"].iloc[0]) == value
    assert pd.isna(frame["id"].iloc[1])


@pytest.mark.parametrize(
    "raw", ["DSN=redshift_fixture;", "Driver={redshift};", "  DSN=redshift:fixture;"]
)
def test_connection_url_raw_odbc_alias_is_opaque(raw):
    assert rewrite_conn(raw) == (raw, "binary")
