"""M2 vendor replacement checks. Use only from the isolated seeded wheel probe."""
from contextlib import closing
import gc
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import time
from urllib.parse import quote, urlencode, urlsplit

ORACLE = runpy.run_path(str(Path(__file__).with_name("oracle.py")))
ROUTES = ("dedicated", "generic", "arrow311", "rows311", "arrow310", "rows310")
# Cross both driver chunk boundaries and the 64 KiB boundary, with distinct tails.
LOB_ROW = bytes(range(256)) * 256 + b"\xff", "aB9-" * 16384 + "!"
STREAM_ROWS = 6**4 * 3
BATCH = 16
ASE_SETUP = "set textsize 131072"
DB2_OPTIONS = {"LongDataCompat": 1, "BlockLobs": 0, "MaxLOBBlockSize": 4 * 2**20}


def seed(cursor, db):
    # Only the existing Rust testcontainer has this private child and schema.
    types = ("payload blob(128K), long_text clob(128K)" if db == "db2"
             else "payload image null, long_text text null")
    cursor.execute(f"create table cx_m2_lobs (id int not null, {types})")
    cursor.execute("insert into cx_m2_lobs values (1, ?, ?)", *LOB_ROW)
    cursor.execute("insert into cx_m2_lobs values (2, null, null)")
    length = "length" if db == "db2" else "datalength"
    cursor.execute(f"select {length}(payload), {length}(long_text) from cx_m2_lobs where id=1")
    if [tuple(row) for row in cursor.fetchall()] != [tuple(map(len, LOB_ROW))]:
        raise ValueError("seed size")
    cursor.execute("create table cx_m2_digits (digit int not null primary key)")
    for digit in range(6):
        cursor.execute(f"insert into cx_m2_digits values ({digit})")


def fixture_cases(db):
    yield ("lob", "select id, payload, long_text from cx_m2_lobs order by id",
           [(1, *LOB_ROW), (2, None, None)], ["id", "payload", "long_text"])
    if db == "db2":
        sql = ("select cast(X'4772C3BCC39F6520E69DB1E4BAAC' as varchar(32)) as wide_text "
               "from sysibm.sysdummy1")
        expected = [("Grüße 東京",)]
    else:
        sql = "select univarchar_v from dbo.cx_odbc_unicode_edge order by id"
        expected = [("Grüße Tokyo",), (None,)]
    yield "unicode", sql, expected, ["wide_text" if db == "db2" else "univarchar_v"]
    # The source stores local civil time and the offset as distinct fields.
    # Do not infer a zone from the observer machine or silently assume UTC.
    sql = ("select created_at, cast(case when id=1 then '+05:45' else '-03:30' end "
           "as varchar(6)) as utc_offset from cx_odbc_edge order by id")
    rows = next(ORACLE["cases"](db))[2]
    expected = [(rows[0][-1], "+05:45"), (rows[1][-1], "-03:30")]
    yield "temporal", sql, expected, ["created_at", "utc_offset"]


def stream_sql(windowed=False):
    # Four base-six digits plus one base-three digit. Validate every key once.
    expr = " + ".join(f"{alias}.digit*{factor}"
                      for alias, factor in zip("abcde", (1, 6, 36, 216, 1296), strict=True))
    tables = ", ".join(f"cx_m2_digits {alias}" for alias in "abcde")
    sql = (f"select {expr} as id, t.payload, t.long_text from cx_m2_lobs t, {tables} "
           "where t.id=1 and e.digit<3")
    if not windowed:
        return [sql]
    # One octet-identical, immutable fixture. Limit each cursor to 216 keys.
    return [f"{sql} and d.digit={d} and e.digit={e}"
            for e in range(3) for d in range(6)]


def check_stream(chunks, partial=False):
    seen = bytearray(STREAM_ROWS)
    for chunk in chunks:
        if not 0 < len(chunk) <= BATCH:
            raise ValueError("batch")
        for key, payload, text in chunk:
            if type(key) is not int or not 0 <= key < STREAM_ROWS or seen[key]:
                raise ValueError("key")
            if type(payload) is not bytes or (payload, text) != LOB_ROW:
                raise ValueError("value")
            seen[key] = 1
        if partial:
            return
    if partial or not all(seen):
        raise ValueError("incomplete")


def read(db, route, sql, names, *, piecewise=False):
    import pyodbc

    raw = os.environ[db.upper() + "_ODBC_CONN"]
    if db == "db2":
        # IBM CLI can describe native BLOB/CLOB as standard ODBC long data.
        raw = raw.rstrip(";") + ";" + "".join(f"{k}={v};" for k, v in DB2_OPTIONS.items())
    if route.startswith("rows"):
        with closing(pyodbc.connect(raw, autocommit=True, timeout=10)) as conn:
            conn.timeout = 30
            with closing(conn.cursor()) as cursor:
                if db == "sybase":
                    cursor.execute(ASE_SETUP)
                cursor.execute(sql)
                if [c[0].lower() for c in cursor.description] != names:
                    raise ValueError("labels")
                while batch := cursor.fetchmany(BATCH):
                    yield [tuple(row) for row in batch]
        return

    if route.startswith("arrow"):
        from arrow_odbc import connect

        conn = connect(raw, login_timeout_sec=10)
        if db == "sybase":
            conn.execute(ASE_SETUP, query_timeout_sec=30)
        reader = conn.read_arrow_batches(
            sql, batch_size=BATCH, query_timeout_sec=30,
            max_text_size=131072, max_binary_size=131072, max_bytes_per_batch=8 * 2**20)
    else:
        import connectorx as cx

        url = (os.environ[db.upper() + "_URL"] if route == "dedicated"
               else "odbc:///?odbc_connect=" + quote(raw, safe=""))
        if db == "db2" and route == "dedicated":
            url += "&" + urlencode(DB2_OPTIONS)
        strategy = "piecewise" if db == "db2" or piecewise else "bounded"
        reader = cx.read_sql(url + f"&lob_strategy={strategy}&query_timeout_secs=30",
                             sql, return_type="arrow_stream", batch_size=BATCH,
                             pre_execution_query=ASE_SETUP if db == "sybase" else None)
    try:
        for batch in reader:
            yield ORACLE["check"](batch, "arrow", names, None)
    finally:
        if not route.startswith("arrow"):
            reader.close()


def piecewise_control(route, read_errors):
    """Keep the failed ASE mode visible. Never accept truncation or a partial batch."""
    _, sql, expected, names = next(fixture_cases("sybase"))
    reason = {"generic": "ambiguous", "dedicated": "invalid"}[route]
    actual = []
    try:
        with closing(read("sybase", route, sql, names, piecewise=True)) as chunks:
            for chunk in chunks:
                actual.extend(chunk)
    except read_errors as exc:
        if actual or f"{reason} SQLGetData length" not in str(exc):
            raise
        return reason
    ORACLE["compare"](expected, actual, True)
    return "exact"


def checks(db, route, windowed):
    import arrow_odbc
    import pyarrow as pa
    import pyodbc

    def small(sql, expected, names):
        with closing(read(db, route, sql, names)) as chunks:
            ORACLE["compare"](expected, [r for chunk in chunks for r in chunk], True)

    for _, sql, rows, names in fixture_cases(db):
        yield lambda q=sql, r=rows, n=names: small(q, r, n)

    def drain():
        for statement in stream_sql(windowed):
            yield from read(db, route, statement, ["id", "payload", "long_text"])

    def stream(partial):
        with closing(drain()) as chunks:
            check_stream(chunks, partial)
            return time.monotonic()

    def error():
        # Diagnostic build for #132. Mark only the missing-table request.
        # Recovery is a valid read and must be counted outside this interval.
        trace = route in ("dedicated", "generic")
        try:
            if trace:
                print(f"\nM2_BAD_BEGIN {route}", file=sys.stderr, flush=True)
            try:
                with closing(read(db, route, "select id from cx_m2_absent", ["id"])) as chunks:
                    list(chunks)
            finally:
                if trace:
                    print(f"\nM2_BAD_END {route}", file=sys.stderr, flush=True)
        except (pyodbc.Error, arrow_odbc.Error, RuntimeError, pa.ArrowException):
            small("select id from cx_odbc_edge where id=1", [(1,)], ["id"])
            return
        raise ValueError("silent error")

    yield lambda: stream(True)
    yield error
    yield lambda: stream(False)


def probe(db, route, windowed):
    import resource
    import arrow_odbc
    import pyarrow as pa
    import pyodbc

    if (os.environ.get(f"CONNECTORX_{db.upper()}_TESTCONTAINER") != "1"
            or urlsplit(os.environ[db.upper() + "_URL"]).hostname not in ("127.0.0.1", "localhost", "::1")
            or sys.version_info[:2] != ((3, 10) if route.endswith("310") else (3, 11))):
        raise ValueError("environment")
    pyodbc.pooling = False
    if db == "sybase" and route in ("generic", "dedicated"):
        # Isolated worker only. Allow room for FreeTDS hex, including its prefix.
        prefix = "SYBASE" if route == "dedicated" else "ODBC"
        os.environ[prefix + "_MAX_STR_LEN"] = str(256 * 1024)
        os.environ[prefix + "_BATCH_SIZE"] = str(BATCH)
    count = ("select count(*) from table(mon_get_connection(null,-1)) as t "
             "where session_auth_id=current user" if db == "db2" else
             "select count(*) from master..sysprocesses where suid=suser_id()")
    with closing(pyodbc.connect(os.environ[db.upper()+"_ODBC_CONN"], autocommit=True,
                                timeout=10)) as observer:
        observer.timeout = 10
        cursor = observer.cursor()
        baseline = cursor.execute(count).fetchone()[0]
        if baseline < 1:
            raise ValueError("observer")

        def recovered(start=None):
            deadline = (start or time.monotonic()) + 10
            gc.collect()
            while cursor.execute(count).fetchone()[0] != baseline:
                if time.monotonic() >= deadline:
                    return False
                time.sleep(0.05)
            return time.monotonic() < deadline

        results = []
        for index, check in enumerate(checks(db, route, windowed)):
            result = "P"
            close_start = None
            try:
                close_start = check()
            except ValueError as exc:
                if str(exc) in ("schema", "labels", "sequence", "timestamp", "key", "value",
                                "incomplete", "batch", "silent error"):
                    print(f"M2 value {route} {index} {exc}", file=sys.stderr)
                result = "S" if str(exc) in ("schema", "timestamp", "labels") else "V"
            except (pyodbc.Error, arrow_odbc.Error, pa.ArrowException, RuntimeError) as exc:
                result = "R"
                for category in ("timeout", "truncated", "precision", "unsupported", "batch limit",
                                 "Truncation", "exceeds maximum",
                                 "ambiguous SQLGetData", "invalid SQLGetData",
                                 "inconsistent SQLGetData", "SQLGetData",
                                 "22001", "22003", "HYT00", "HY000"):
                    if category in str(exc):
                        print(f"M2 read {route} {index} {category}", file=sys.stderr)
                        break
            if not recovered(close_start):
                result = "L"
            if (index == 5 and result == "P"
                    and resource.getrusage(resource.RUSAGE_SELF).ru_maxrss > 384 * 1024):
                result = "B"
            results.append(result)
        if db == "sybase" and route in ("generic", "dedicated"):
            guard = piecewise_control(route, (RuntimeError, pa.ArrowException))
            if not recovered():
                raise ValueError("piecewise cleanup")
            print(f"\nM2_GUARD sybase {route} {guard}", file=sys.stderr, flush=True)
    print("".join(results))


def profiles(db):
    return ("MIG", "RANGE") if db == "db2" else ("MIG",)


def observed(db, output):
    records = [line for line in output.splitlines() if line.startswith(("M2_MIG ", "M2_RANGE "))]
    keys = [f"M2_{mode} {db} {route}" for mode in profiles(db) for route in ROUTES]
    if len(records) != len(keys) or not all(
            re.fullmatch(rf"{key} [PRSVLB]{{6}}", record)
            for key, record in zip(keys, records, strict=True)):
        raise ValueError("incomplete migration matrix")
    return records


def qualify(db):
    for mode in profiles(db):
        for route in ROUTES:
            python = os.environ["CONNECTORX_ALT_310"] if route.endswith("310") else sys.executable
            result = subprocess.run([python, "-I", __file__, db, route, mode],
                                    stdout=subprocess.PIPE, text=True, timeout=180, check=True)
            flags = result.stdout.strip()
            if not re.fullmatch("[PRSVLB]{6}", flags):
                raise ValueError("invalid result")
            print(f"\nM2_{mode} {db} {route} {flags}", flush=True)


if __name__ == "__main__":
    client = "worker"
    try:
        backend, client, mode = sys.argv[1:]
        if backend not in ("db2", "sybase") or client not in ROUTES or mode not in profiles(backend):
            raise ValueError("fixture")
        probe(backend, client, mode == "RANGE")
    except Exception as error:
        # Never report driver diagnostics or connection details.
        trace = error.__traceback__
        while trace.tb_next and trace.tb_next.tb_frame.f_code.co_filename == __file__:
            trace = trace.tb_next
        site = client if client in ROUTES else "worker"
        print(f"M2 site {site} {trace.tb_lineno}", file=sys.stderr)
        raise SystemExit(1) from None
