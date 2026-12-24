"""Check the installed wheel against the isolated Rust testcontainer, never a configured server."""
from contextlib import closing
import gc
import runpy
import os
from pathlib import Path
import resource
import subprocess
import sys
import time
from urllib.parse import quote, urlsplit
from decimal import Decimal

import connectorx as cx
import connectorx.connectorx as extension
import pyarrow as pa
import pyodbc


def check_values(url, vendor):
    # Use string literals for the cast to avoid any intermediate approximate number.
    for precision in ([28, 29, 31] if vendor == "db2" else [28, 29, 31, 38]):
        number = "-" + "9" * (precision - 6) + ".123456"
        sql = f"select cast('{number}' as decimal({precision},6)) as amount, payload, nullable_text " \
              "from cx_odbc_edge where id=1"
        for kind in ("arrow", "arrow_stream", "pandas", "polars"):
            result = cx.read_sql(url, sql, return_type=kind)
            if kind == "arrow_stream":
                result = result.read_all()
            if kind == "pandas":
                assert result.shape == (1, 3) and result.isna().iloc[0, 2]
                row = (*result.iloc[0, :2], None)
            elif kind == "polars":
                assert result.shape == (1, 3)
                row = result.row(0)
            else:
                assert result.num_rows == 1 and result.schema.field(0).type == pa.decimal128(precision, 6)
                row = tuple(column[0].as_py() for column in result.columns)
            assert row == (Decimal(number), bytes.fromhex("000102ff"), None)


def wait_empty(sessions, start):
    while sessions():
        assert time.monotonic() - start < 10
        time.sleep(0.05)
    return round(1000 * (time.monotonic() - start))


def check_readers(url, vendor, sessions):
    table = "RISK_SCHEMA.RISK_RESULTS" if vendor == "db2" else "dbo.cx_odbc_partition_edge"
    query = (f"select cast('x' as varchar(1000)) as payload "
             f"from {table} a, {table} b, {table} c, {table} d")
    # Trailing isolation clauses must remain separate on Db2. Otherwise
    # its UNION ALL optimisation deliberately uses just one connection.
    suffix = " with ur" if vendor == "db2" else ""
    query += suffix
    reader = cx.read_sql(url + "&max_connections=16&query_timeout_secs=10",
                         [query] * 16, return_type="arrow_stream", batch_size=16)
    deadline = time.monotonic() + 15
    while sessions() < 8:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    time.sleep(0.25)
    assert sessions() == 8
    assert reader.read_next_batch().num_rows == 16
    start = time.monotonic()
    reader.close()
    del reader
    gc.collect()
    drop = wait_empty(sessions, start)

    reader = cx.read_sql(url + "&max_connections=1", ["select id from cx_odbc_edge" + suffix,
                         "select id from cx_missing_fixture"], return_type="arrow_stream", batch_size=1)
    start = time.monotonic()
    try:
        reader.read_all()
    except (RuntimeError, pa.ArrowException) as exc:
        assert "worker failed" in str(exc)
    else:
        raise AssertionError("worker failure looked like EOF")
    del reader
    gc.collect()
    return drop, wait_empty(sessions, start)


def blocked_read(url, vendor):
    # A separate observer has updated this row without committing.
    query = ("select name from cx_odbc_edge where id=1 with rs" if vendor == "db2"
             else "select name from cx_odbc_edge holdlock where id=1")
    start = time.monotonic()
    try:
        cx.read_sql(url + "&query_timeout_secs=1", query, return_type="arrow_stream").read_all()
    except (RuntimeError, pa.ArrowException) as error:
        elapsed = round(1000 * (time.monotonic() - start))
        assert 700 <= elapsed < 10000
        assert any(word in str(error).lower() for word in ("timeout", "timed out", "hyt00", "cancel"))
        print(elapsed)
    else:
        raise AssertionError("locked read completed")


def check(vendor, url):
    pyodbc.pooling = False
    db = pyodbc.connect(os.environ[vendor.upper() + "_ODBC_CONN"], autocommit=True, timeout=10)
    try:
        db.timeout = 10
        cursor = db.cursor()
        count = ("select count(*) from table(mon_get_connection(null,-1)) as t "
                 "where session_auth_id=current user" if vendor == "db2" else
                 "select count(*) from master..sysprocesses where suid=suser_id()")
        baseline = cursor.execute(count).fetchone()[0]
        assert baseline >= 1

        def sessions():
            return cursor.execute(count).fetchone()[0] - baseline

        migration = runpy.run_path(str(Path(__file__).parent / "m2/migration.py"))
        # FreeTDS keeps the observer's SELECT active after fetchone().
        with closing(pyodbc.connect(os.environ[vendor.upper() + "_ODBC_CONN"],
                                    autocommit=True, timeout=10)) as setup:
            setup.timeout = 30
            with closing(setup.cursor()) as seed_cursor:
                migration["seed"](seed_cursor, vendor)
        wait_empty(sessions, time.monotonic())
        migration["qualify"](vendor)
        wait_empty(sessions, time.monotonic())
        check_values(url, vendor)
        generic = "odbc:///?odbc_connect=" + quote(os.environ[vendor.upper()+"_ODBC_CONN"], safe="")
        oracle = runpy.run_path(str(Path(__file__).parent / "m2/oracle.py"))
        oracle["qualify"](vendor, {"generic": generic, "dedicated": url})
        oracle["baseline"](vendor, os.environ[vendor.upper()+"_ODBC_CONN"])
        gc.collect()
        wait_empty(sessions, time.monotonic())
        drop, worker = check_readers(url, vendor, sessions)
        # Keep the observer in autocommit. FreeTDS cannot switch modes
        # while the session counter still has an active result.
        with closing(pyodbc.connect(os.environ[vendor.upper() + "_ODBC_CONN"],
                                    autocommit=False, timeout=10)) as writer:
            writer.timeout = 10
            try:
                writer.execute("update cx_odbc_edge set name='locked' where id=1").close()
                probe = subprocess.run([sys.executable, "-I", __file__, vendor, "blocked"],
                                       capture_output=True, text=True, timeout=15, check=True)
                timeout = int(probe.stdout.strip())
            finally:
                writer.rollback()
        wait_empty(sessions, time.monotonic())
        assert cx.read_sql(url, "select name from cx_odbc_edge where id=1",
                           return_type="arrow").column(0)[0].as_py() == "alpha"
        wait_empty(sessions, time.monotonic())
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        print(f"\nCX_VENDOR {vendor} sessions=8 rss_kib={rss} drop_ms={drop} "
              f"worker_ms={worker} timeout_ms={timeout}", flush=True)
    finally:
        db.close()


if __name__ == "__main__":
    try:
        backend = sys.argv[1]
        assert backend in ("db2", "sybase") and "site-packages" in Path(extension.__file__).parts
        assert os.environ.get(f"CONNECTORX_{backend.upper()}_TESTCONTAINER") == "1"
        fixture = os.environ[backend.upper() + "_URL"]
        assert urlsplit(fixture).hostname in ("127.0.0.1", "localhost", "::1")
        if sys.argv[2:] == ["blocked"]:
            blocked_read(fixture, backend)
        else:
            check(backend, fixture)
    except Exception as error:
        trace = error.__traceback__
        while trace.tb_next is not None and trace.tb_next.tb_frame.f_code.co_filename == __file__:
            trace = trace.tb_next
        print(f"Vendor probe failed at line {trace.tb_lineno}", file=sys.stderr)
        if trace.tb_next and Path(trace.tb_next.tb_frame.f_code.co_filename).name == "migration.py":
            print(f"M2 site fixture {trace.tb_next.tb_lineno}", file=sys.stderr)
        if isinstance(error, pyodbc.Error) and error.args:
            print(f"Observer SQLSTATE {error.args[0][:5]}", file=sys.stderr)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            import re
            for number in re.findall(r"Vendor probe failed at line (\d+)", error.stderr):
                print(f"Vendor probe failed at line {number}", file=sys.stderr)
        raise SystemExit(1) from None
