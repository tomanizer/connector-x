"""Exercise an installed private wheel using a disposable loopback PostgreSQL."""
import gc
import runpy
import os
import resource
import secrets
import subprocess
import time
from decimal import Decimal
from pathlib import Path

import connectorx as cx
import psycopg2
import pyarrow as pa


def docker(*args, **kwargs):
    return subprocess.check_output(["docker", *args], text=True, **kwargs).strip()


def sessions(cursor):
    cursor.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
        "AND pid<>pg_backend_pid() AND backend_type='client backend'"
    )
    return cursor.fetchone()[0]


def wait_for_disconnect(cursor, start):
    while time.monotonic() - start < 5:
        if sessions(cursor) == 0:
            print(f"session recovery {time.monotonic() - start:.3f}s")
            return
        time.sleep(0.05)
    raise AssertionError("ODBC session still present after five seconds")


def check_session_limit(url, cursor):
    # More producers than permits and enough rows to fill the four-batch queue.
    # Only the ODBC workers use the database besides our observer connection.
    queries = [
        f"SELECT {i}::integer AS part, 'x'::varchar(16384) AS payload "
        "FROM generate_series(1, 1024)"
        for i in range(16)
    ]
    reader = cx.read_sql(url, queries, return_type="arrow_stream", batch_size=32)
    deadline = time.monotonic() + 10
    peak = 0
    while time.monotonic() < deadline:
        peak = max(peak, sessions(cursor))
        assert peak <= 8
        if peak == 8:
            break
        time.sleep(0.05)
    assert peak == 8
    time.sleep(0.25)
    assert sessions(cursor) <= 8
    assert reader.read_next_batch().num_rows == 32
    start = time.monotonic()
    reader.close()
    del reader
    gc.collect()
    wait_for_disconnect(cursor, start)
    table = cx.read_sql(url, queries, return_type="arrow")
    assert table.num_rows == 16 * 1024
    assert set(table.column("part").to_pylist()) == set(range(16))
    assert set(table.column("payload").to_pylist()) == {"x"}
    wait_for_disconnect(cursor, time.monotonic())
    print("Peak observed sessions", peak, "process peak RSS in KiB",
          resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // (1024 if os.uname().sysname == "Darwin" else 1))


def disconnect_during_stream(url, cursor):
    # Only the explicitly marked worker on this private container may be stopped.
    reader = cx.read_sql(url.replace("query_timeout_secs=1", "query_timeout_secs=30"),
                         ["select 1 as id", "select 2 as id from pg_sleep(20) /* m2_worker */"],
                         return_type="arrow_stream", batch_size=1)
    assert reader.read_next_batch().column(0).to_pylist() == [1]
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        cursor.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                       "WHERE pid<>pg_backend_pid() AND state='active' AND query LIKE '%m2_worker%'")
        if cursor.fetchall() == [(True,)]:
            break
        time.sleep(0.02)
    else:
        raise AssertionError("worker never started")
    start = time.monotonic()
    try:
        reader.read_all()
    except (RuntimeError, pa.ArrowException) as exc:
        # Drivers can report transport loss directly through Arrow. The separate
        # missing-table probe below checks the worker-specific diagnostic.
        assert str(exc).strip() and time.monotonic() - start < 5
        print("disconnect raised", type(exc).__name__, flush=True)
    else:
        raise AssertionError("disconnect appeared as EOF")
    del reader
    gc.collect()
    wait_for_disconnect(cursor, start)


def check(port, password, cursor):
    native = cx.ConnectionUrl(
        backend="postgresql", server="127.0.0.1", port=port, database="postgres",
        username="postgres", password=password,
    )
    compound = cx.read_sql(native, "SELECT 1 AS id UNION ALL SELECT 1 UNION ALL SELECT 3")
    assert sorted(compound["id"].tolist()) == [1, 1, 3]
    page = cx.read_sql(
        native,
        "SELECT id FROM generate_series(1, 20) AS t(id) ORDER BY id DESC "
        "OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY",
        partition_on="id", partition_num=2,
    )
    assert sorted(page["id"].tolist()) == [6, 7, 8, 9, 10]

    for kind in ("arrow", "arrow_stream"):
        print("checking native PostgreSQL setup", kind, flush=True)
        repeated = cx.read_sql(
            native, "SELECT int4range(1, 2), int4range(3, 4), 7 AS x, 8 AS x",
            return_type=kind,
        )
        if kind == "arrow_stream":
            repeated = repeated.read_all()
        assert repeated.column_names == ["int4range", "int4range", "x", "x"]
        assert [c.to_pylist() for c in repeated.columns] == [["[1,2)"], ["[3,4)"], [7], [8]]
        rows = cx.read_sql(
            native, "SELECT x FROM cx_session_setup", return_type=kind,
            pre_execution_query=[
                "CREATE TEMPORARY TABLE cx_session_setup (x INTEGER)",
                "INSERT INTO cx_session_setup VALUES (1)",
            ],
        )
        if kind == "arrow_stream":
            rows = rows.read_all()
        assert rows.column(0).to_pylist() == [1]

    url = cx.ConnectionUrl(
        backend="odbc", server="127.0.0.1", port=port, database="postgres",
        username="postgres", password=password, driver="PostgreSQL Unicode",
        database_options={"max_connections": "1", "query_timeout_secs": "1", "lob_strategy": "piecewise"},
    )
    scripts = Path(__file__).parent
    cursor.execute((scripts / "odbc_postgres.sql").read_text().split("drop table if exists cx_odbc_perf;")[0])
    qualify = runpy.run_path(str(scripts / "m2/oracle.py"))["qualify"]
    qualify("postgres", {"generic": url})
    disconnect_during_stream(url, cursor)
    query = "SELECT amount, payload, label, missing FROM fixture"
    seed = [
        "CREATE TEMP TABLE fixture (amount numeric(38,10), payload bytea, label varchar(10), missing integer)",
        "INSERT INTO fixture VALUES (-1234567890123456789012345678.1234567890, "
        "decode('00abff00','hex'), '東京', NULL)",
    ]
    expected = [Decimal("-1234567890123456789012345678.1234567890"), bytes.fromhex("00abff00"), "東京", None]
    for kind in ("arrow", "arrow_stream", "pandas", "polars"):
        print("checking", kind, flush=True)
        options = {} if kind == "pandas" else {"return_type": kind}
        data = cx.read_sql(url, query, pre_execution_query=seed, **options)
        if kind == "arrow_stream":
            data = data.read_all()
        if kind == "pandas":
            assert data.shape == (1, 4) and data.isna().iloc[0, 3]
            row = [*data.iloc[0, :3], None]
        elif kind == "polars":
            assert data.shape == (1, 4)
            row = list(data.row(0))
        else:
            assert data.schema.field(0).type == pa.decimal128(38, 10)
            assert data.num_rows == 1
            row = list(data.to_pylist()[0].values())
        assert row == expected
        empty = cx.read_sql(url, query + " WHERE FALSE", pre_execution_query=seed, **options)
        if kind == "arrow_stream":
            assert empty.schema == data.schema
        else:
            assert empty.shape == (0, 4)
            assert list(empty.column_names if kind == "arrow" else empty.columns) == [
                "amount", "payload", "label", "missing"
            ]
    integers = cx.read_sql(
        url, "SELECT id FROM (VALUES (9007199254740993::bigint), (NULL)) t(id) ORDER BY id"
    )
    assert int(integers["id"].iloc[0]) == 9007199254740993
    assert integers["id"].isna().iloc[1]
    reader = cx.read_sql(url, "SELECT generate_series(1, 100000) AS id",
                         return_type="arrow_stream", batch_size=16)
    assert reader.read_next_batch().num_rows == 16
    time.sleep(0.25)
    start = time.monotonic()
    reader.close()
    del reader
    gc.collect()
    wait_for_disconnect(cursor, start)
    print("checking session limit", flush=True)
    check_session_limit(url.replace("max_connections=1", "max_connections=16")
                        .replace("query_timeout_secs=1", "query_timeout_secs=10"), cursor)
    for name, sql in (
        ("setup", "SELECT * FROM missing_fixture"),
        ("worker", ["SELECT 1 AS id", "SELECT * FROM missing_fixture"]),
        ("timeout", "SELECT 1 AS id FROM pg_sleep(8)"),
    ):
        print("checking", name, flush=True)
        start = time.monotonic()
        reader = None
        try:
            reader = cx.read_sql(url, sql, return_type="arrow_stream", batch_size=1)
            reader.read_all()
        except (RuntimeError, pa.ArrowException) as error:
            if name == "worker":
                assert reader is not None and "worker failed" in str(error)
            if name == "timeout":
                assert 0.7 <= time.monotonic() - start < 5
        else:
            raise AssertionError(f"{name} failure looked like successful EOF")
        del reader
        gc.collect()
        wait_for_disconnect(cursor, start)


def main():
    import connectorx.connectorx as extension
    assert "site-packages" in Path(extension.__file__).parts
    password = secrets.token_hex(24)
    cid = docker("run", "--rm", "-d", "-p", "127.0.0.1::5432", "-e",
                 "POSTGRES_PASSWORD", "postgres:16", env=dict(os.environ, POSTGRES_PASSWORD=password))
    try:
        port = int(docker("port", cid, "5432/tcp").rsplit(":", 1)[1])
        for _ in range(90):
            try:
                db = psycopg2.connect(host="127.0.0.1", port=port, user="postgres",
                                      password=password, dbname="postgres", connect_timeout=2)
                break
            except psycopg2.OperationalError:
                time.sleep(1)
        else:
            raise RuntimeError("PostgreSQL unavailable")
        db.autocommit = True
        print("PostgreSQL", db.server_version, "Arrow", pa.__version__)
        with db.cursor() as cursor:
            check(port, password, cursor)
        db.close()
    finally:
        docker("stop", "-t", "2", cid)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Never emit driver diagnostics or fixture credentials to Actions logs.
        trace = exc.__traceback__
        while trace.tb_next:
            trace = trace.tb_next
        categories = ("decimal", "precision", "truncat", "driver", "authentication",
                      "timeout", "time out", "pre_execution", "encoding", "unsupported",
                      "already exists", "unexpected", "invalid", "syntax", "overflow", "parse", "connection")
        reasons = [word for word in categories if word in str(exc).lower()]
        raise SystemExit(f"Python smoke failed at line {trace.tb_lineno} ({type(exc).__name__}) {reasons}") from None
