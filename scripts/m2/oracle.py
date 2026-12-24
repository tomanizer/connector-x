"""M2 v1. No database client is used to construct the reference rows."""
from collections import Counter
import datetime as dt
from decimal import Decimal
from hashlib import sha256
from pathlib import Path


def typed(value):
    if isinstance(value, Decimal):
        return Decimal, value.as_tuple()
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None or getattr(value, "nanosecond", 0):
            raise ValueError("timestamp")
        return dt.datetime, value.isoformat(timespec="microseconds")
    return type(value), value


def compare(expected, actual, ordered):
    def keys(rows):
        return [tuple(map(typed, row)) for row in rows]

    left, right = keys(expected), keys(actual)
    if ordered:
        if left != right:
            raise ValueError("sequence")
    elif Counter(left) != Counter(right):
        raise ValueError("multiplicity")


def cases(db):
    ase = db == "sybase"
    rows = [
        (1, Decimal("123.4567"), bytes.fromhex("000102ff"), "x"*64, None,
         "Grüße 東京" if db == "postgres" else "Grusse Tokyo",
         dt.datetime(2024, 1, 1, 12, 34, 56, 123000 if ase else 123456)),
        (2, Decimal("-9.0001"), b"hello", "short", "present", "plain",
         dt.datetime(2024, 1, 2, microsecond=0 if ase else 1)),
    ]
    names = "id amount payload long_text nullable_text wide_text created_at".split()
    sql = f"select {', '.join(names)} from cx_odbc_edge"
    yield "ordered", sql + " order by id", rows, names, (18, 4)
    yield "empty", sql + " where id < 0", [], names, (18, 4)
    parts = [sql + " where id <= 1", sql + " where id > 1"] + [sql + " where id = 1"]*3
    yield "skew", parts, rows + rows[:1]*3, names, (18, 4)
    for digits in ([28, 29, 31] if db == "db2" else [28, 29, 31, 38]):
        for sign in ("", "-"):
            number = sign + "9"*(digits-6) + ".999999"
            sql = (f"select cast('{number}' as decimal({digits},6)) as amount, payload "
                   "from cx_odbc_edge where id=1")
            yield f"d{sign}{digits}", sql, [(Decimal(number), rows[0][2])], ["amount", "payload"], (digits, 6)
    if db == "postgres":
        yield "lob", "select payload, long_text from cx_odbc_lob order by id", [
            (b"\xab"*128, "lob-text-"*32), (None, None)], ["payload", "long_text"], None


def check(data, kind, names, decimal):
    import pyarrow as pa

    if kind == "arrow_stream":
        data = data.read_all()
    if kind == "pandas":
        import pandas as pd

        # pandas 3 uses NaN for missing strings. No floating columns in this fixture.
        labels = data.columns
        rows = [tuple(None if pd.isna(v) else v for v in row)
                for row in data.itertuples(index=False, name=None)]
    else:
        if kind == "polars":
            data = data.to_arrow()
        labels = data.column_names
        for name, field in zip(names, data.schema, strict=True):
            t = field.type
            valid = {
                "id": pa.types.is_signed_integer(t),
                "payload": pa.types.is_binary(t) or pa.types.is_large_binary(t),
                "created_at": pa.types.is_timestamp(t) and t.tz is None,
                "amount": decimal is not None and t == pa.decimal128(*decimal),
            }
            if not valid.get(name, pa.types.is_string(t) or pa.types.is_large_string(t)):
                raise ValueError("schema")
        rows = list(zip(*(c.to_pylist() for c in data.columns), strict=True))
    if [c.lower() for c in labels] != names:
        raise ValueError("labels")
    return rows


def qualify(db, routes):
    import connectorx as cx

    seed = Path(__file__).resolve().parents[1] / f"odbc_{db}.sql"
    digest = sha256(seed.read_bytes()).hexdigest()
    failures = total = 0
    for route, url in routes.items():
        for case, sql, expected, names, decimal in cases(db):
            for kind in ("arrow", "arrow_stream", "pandas", "polars"):
                total += 1
                try:
                    options = {"batch_size": 1} if kind == "arrow_stream" else {}
                    data = cx.read_sql(url, sql, return_type=kind, **options)
                    actual = check(data, kind, names, decimal)
                    compare(expected, actual, isinstance(sql, str))
                except Exception as exc:
                    failures += 1
                    reason = str(exc) if type(exc) is ValueError and str(exc) in (
                        "schema", "timestamp", "labels", "sequence", "multiplicity") else "read"
                    print(f"M2_FAIL {db} {route} {case} {kind} {reason}", flush=True)
    print(f"M2_V1 {db} {digest} total={total} failed={failures} skipped=0", flush=True)
    if failures or total != {"db2": 72, "sybase": 88, "postgres": 48}[db]:
        raise ValueError("qualification incomplete")


def baseline(db, raw):
    """Compare independent clients. Retain rejected cases and never time them."""
    from contextlib import closing
    import arrow_odbc
    import pyodbc
    import polars as pl
    import pyarrow as pa

    # The largest vendor fixture cell here is 64 characters. Avoid buffers
    # sized for arbitrary TEXT columns. Actual bytes still have to match.
    options = dict(max_text_size=1024, max_binary_size=1024, query_timeout_sec=10)
    for client in ("pyodbc", "arrow_odbc", "polars_odbc"):
        outcomes = []
        for _, sql, expected, names, decimal in cases(db):
            actual = []
            reason = "R"
            try:
                for part in [sql] if isinstance(sql, str) else sql:
                    if client == "pyodbc":
                        # FreeTDS cannot share the active session-count cursor.
                        with closing(pyodbc.connect(raw, autocommit=True, timeout=10)) as conn:
                            conn.timeout = 10
                            cursor = conn.cursor()
                            cursor.execute(part)
                            if [c[0].lower() for c in cursor.description] != names:
                                raise ValueError("labels")
                            if decimal and cursor.description[names.index("amount")][4:6] != decimal:
                                raise ValueError("schema")
                            actual.extend(tuple(row) for row in cursor.fetchall())
                    elif client == "arrow_odbc":
                        batches = arrow_odbc.read_arrow_batches_from_odbc(
                            query=part, connection_string=raw, batch_size=4096,
                            **options)
                        table = pa.Table.from_batches(batches, schema=batches.schema)
                        del batches
                        actual.extend(check(table, "arrow", names, decimal))
                    else:
                        frame = pl.read_database(part, raw, batch_size=4096, execute_options=options)
                        actual.extend(check(frame, "polars", names, decimal))
                reason = "V"
                compare(expected, actual, isinstance(sql, str))
                outcomes.append("P")
            except (pyodbc.Error, arrow_odbc.Error, pa.ArrowException,
                    pl.exceptions.PolarsError, ValueError, RuntimeError) as exc:
                if type(exc) is ValueError and str(exc) in ("labels", "schema", "timestamp"):
                    reason = "S"
                outcomes.append(reason)
        print(f"M2_ALT {db} {client} {''.join(outcomes)}", flush=True)
