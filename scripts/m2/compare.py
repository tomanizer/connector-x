"""Synthetic PostgreSQL study. Execute with -I. Only emit allowlisted counters."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from hashlib import sha256
import importlib.metadata as md
import json
import os
from pathlib import Path
import platform
from queue import Queue
import random
import resource
import secrets
import selectors
import gc
from statistics import median
import subprocess
import sys
import time
from urllib.parse import quote

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

now = time.perf_counter
BATCH = 4096
SMALL = 65536
LARGE = 524288
IMAGE = "postgres@sha256:a58e0deb74f7f4e9241cabc21dc18b9ba9d1e6d311fe099edbfd52fc8692c811"
SEED = 20261219
WIDTH = {SMALL: 64, LARGE: 1024}
DDL = """CREATE TABLE bench AS SELECT i::integer AS id,
CASE WHEN i%10=0 THEN i ELSE 0 END::integer AS bucket,
repeat('x',1024)::varchar(1024) AS payload FROM generate_series(0,524287) i"""
CX = {"fork", "native", "upstream", "prepare"}


def queries(rows, parts):
    if rows % parts:
        raise ValueError("partitions")
    return [f"SELECT id, bucket, left(payload,{WIDTH[rows]})::varchar({WIDTH[rows]}) AS payload "
            f"FROM bench WHERE id >= {i*rows//parts} AND id < {(i+1)*rows//parts}"
            for i in range(parts)]


class Oracle:
    def __init__(self, rows, width):
        self.seen = np.zeros(rows, dtype=bool)
        self.payload = "x"*width

    def add(self, batch):
        if (batch.schema.names != ["id", "bucket", "payload"]
                or any(c.null_count for c in batch.columns)
                or not all(pa.types.is_signed_integer(c.type) for c in batch.columns[:2])
                or not (pa.types.is_string(batch.column(2).type)
                        or pa.types.is_large_string(batch.column(2).type))):
            raise ValueError("schema")
        if not batch.num_rows:
            return
        ids = batch.column(0).to_numpy()
        if (ids.min() < 0 or ids.max() >= self.seen.size
                or np.unique(ids).size != ids.size or self.seen[ids].any()):
            raise ValueError("key")
        if not np.array_equal(batch.column(1).to_numpy(), np.where(ids % 10 == 0, ids, 0)):
            raise ValueError("bucket")
        if not pc.all(pc.equal(batch.column(2), self.payload)).as_py():
            raise ValueError("payload")
        self.seen[ids] = True

    def finish(self):
        if not self.seen.all():
            raise ValueError("missing")


def setup(route, kind, site):
    if route in CX:
        sys.path.insert(0, site)
        import connectorx
        if not Path(connectorx.__file__).resolve().is_relative_to(Path(site).resolve()):
            raise ValueError("wheel")
    if route in ("arrow_odbc", "polars_odbc"):
        import arrow_odbc
    if route == "pyodbc":
        import pyodbc
        pyodbc.pooling = False
    if route == "psycopg":
        import psycopg
    if kind == "pandas":
        import pandas
    if kind == "polars":
        import polars


def partition(route, sql, raw, native):
    if route == "arrow_odbc":
        import arrow_odbc
        yield from arrow_odbc.read_arrow_batches_from_odbc(
            query=sql, connection_string=raw, batch_size=BATCH, query_timeout_sec=60)
        return
    if route == "pyodbc":
        import pyodbc
        db = pyodbc.connect(raw, timeout=10)
        # psqlODBC rejects SQL_ATTR_CONNECTION_TIMEOUT. The fixture sets statement_timeout.
    else:
        import psycopg
        db = psycopg.connect(native, connect_timeout=10, options="-c statement_timeout=60000")
    with closing(db):
        with closing(db.cursor() if route == "pyodbc" else db.cursor(name="bench_cursor")) as cur:
            cur.execute(sql)
            while rows := cur.fetchmany(BATCH):
                if any(type(key) is not int or type(bucket) is not int or type(payload) is not str
                       for key, bucket, payload in rows):
                    raise ValueError("schema")
                cols = [pa.array(c, type=t) for c, t in zip(zip(*rows),
                        (pa.int32(), pa.int32(), pa.string()), strict=True)]
                yield pa.record_batch(cols, names=["id", "bucket", "payload"])


def parallel(route, statements, raw, native):
    if len(statements) == 1:
        yield from partition(route, statements[0], raw, native)
        return
    results = Queue(maxsize=2*len(statements))

    def produce(sql):
        try:
            for batch in partition(route, sql, raw, native):
                results.put(batch, timeout=60)
        finally:
            results.put(None, timeout=60)

    with ThreadPoolExecutor(max_workers=len(statements)) as pool:
        workers = [pool.submit(produce, sql) for sql in statements]
        remaining = len(workers)
        while remaining:
            batch = results.get(timeout=70)
            if batch is None:
                remaining -= 1
            else:
                yield batch
        for worker in workers:
            worker.result()


def read(route, kind, statements, raw, native):
    if route in CX:
        import connectorx as cx
        url = ("odbc:///?odbc_connect=" + quote(raw, safe="") +
               "&max_connections=8&query_timeout_secs=60") if route in ("fork", "prepare") else native
        query = statements if len(statements) > 1 else statements[0]
        result = cx.read_sql(url, query, return_type=kind, batch_size=BATCH)
        if kind == "arrow_stream":
            yield from result
            return
    elif route == "polars_odbc":
        import polars as pl
        result = pl.read_database(statements[0], raw, batch_size=BATCH)
    else:
        source = parallel(route, statements, raw, native)
        if kind == "arrow_stream":
            yield from source
            return
        result = pa.Table.from_batches(source)
        if kind == "pandas":
            result = result.to_pandas()
        elif kind == "polars":
            import polars as pl
            result = pl.from_arrow(result)
    yield result


def child(route, kind, rows, parts, site, port, password, probe):
    setup(route, kind, site)
    native = f"postgresql://postgres:{password}@127.0.0.1:{port}/postgres"
    raw = ("Driver={PostgreSQL Unicode};Server=127.0.0.1;Database=postgres;UseDeclareFetch=1;Fetch=4096;"
           f"Port={port};Uid=postgres;Pwd={password};")
    sql = queries(rows, parts)
    if probe == "failure":
        # Fail after successful qualification of this same client and shape.
        try:
            list(read(route, kind, ["select id from cx_m2_absent"], raw, native))
        except Exception as exc:
            return dict(ok=True, exception=type(exc).__name__)
        return dict(ok=False, error="silent")
    if probe == "drop":
        reader = read(route, kind, sql, raw, native)
        first = next(reader)
        if not 0 < first.num_rows < rows:
            return dict(ok=False, error="unbounded")
        start = now()
        reader.close()
        del reader, first
        gc.collect()
        return dict(ok=True, close=now()-start)
    oracle = Oracle(rows, WIDTH[rows])
    first = checked = batches = 0
    cpu = time.process_time()
    start = now()
    for result in read(route, kind, sql, raw, native):
        mark = now()
        if not batches:
            first = mark - start
        batches += 1
        if kind == "pandas":
            result = pa.Table.from_pandas(result, preserve_index=False)
        if kind == "polars":
            result = result.to_arrow()
        oracle.add(result)
        checked += now() - mark
    oracle.finish()
    elapsed = now()-start
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return dict(ok=True, wall=elapsed, first=first, verify=checked, batches=batches,
                rps=rows/elapsed, mibps=rows*(8+WIDTH[rows])/elapsed/2**20,
                rss=peak/(2**20 if sys.platform == "darwin" else 1024),
                cpu=time.process_time()-cpu)


def docker(*args, env=None):
    return subprocess.check_output(["docker", *args], env=env, text=True,
                                   stderr=subprocess.DEVNULL).strip()


@contextmanager
def fixture():
    import psycopg
    password = secrets.token_hex(24)
    cid = docker("run", "-d", "--rm", "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
                 IMAGE, "-c", "shared_preload_libraries=pg_stat_statements", "-c", "statement_timeout=60000",
                 env=dict(os.environ, POSTGRES_PASSWORD=password))
    try:
        port = int(docker("port", cid, "5432/tcp").rsplit(":", 1)[1])
        for _ in range(90):
            try:
                db = psycopg.connect(user="postgres", password=password, host="127.0.0.1",
                                     port=port, connect_timeout=2, autocommit=True)
                break
            except psycopg.OperationalError:
                time.sleep(1)
        else:
            raise RuntimeError("fixture")
        with db:
            db.execute("CREATE EXTENSION pg_stat_statements")
            db.execute(DDL)
            db.execute("ALTER TABLE bench ADD PRIMARY KEY(id)")
            db.execute("VACUUM ANALYZE bench")
            yield db, cid, port, password
    finally:
        docker("stop", "-t", "3", cid)


def server_cpu(cid):
    return int(docker("exec", cid, "cat", "/sys/fs/cgroup/cpu.stat").split()[1])/1e6


def trial(fix, case, site, round_id, probe="read"):
    db, cid, port, password = fix
    route, kind, rows, parts = case
    result = dict(route=route, kind=kind, rows=rows, parts=parts, round=round_id, probe=probe)
    count = ("SELECT count(*) FROM pg_stat_activity WHERE pid<>pg_backend_pid() "
             "AND backend_type='client backend'")
    if db.execute(count).fetchone()[0]:
        raise RuntimeError("dirty fixture")
    db.execute("SELECT pg_stat_statements_reset()")
    server_start = server_cpu(cid)
    peak = samples = 0
    started = now()
    with subprocess.Popen([sys.executable, "-I", __file__, "child"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          env=dict(os.environ, RAYON_NUM_THREADS="8", POLARS_MAX_THREADS="8",
                                   OPENBLAS_NUM_THREADS="1", ODBC_BATCH_SIZE=str(BATCH))) as proc:
        proc.stdin.write(json.dumps([*case, str(site), port, password, probe]).encode()+b"\n")
        proc.stdin.flush()
        # The child stays alive after emitting its result. Measure cleanup while
        # a process exit cannot hide a retained connection.
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            while not selector.select(0.005):
                if now()-started > 180:
                    proc.kill()
                    result.update(ok=False, error="timeout")
                    break
                peak = max(peak, db.execute(count).fetchone()[0])
                samples += 1
        end = now()
        try:
            if "error" not in result:
                try:
                    record = json.loads(proc.stdout.readline())
                    end = record.pop("done")
                    result.update(record)
                except (ValueError, KeyError):
                    result.update(ok=False, error="process")
            while db.execute(count).fetchone()[0] and now()-end < 10:
                time.sleep(0.005)
            result.update(sessions=peak, samples=samples, recovery=now()-end)
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                result.update(ok=False, error="exit")
        if proc.returncode and result.get("ok"):
            result.update(ok=False, error="process")
    result["server_cpu"] = server_cpu(cid)-server_start
    calls, db_ms, hits, reads = db.execute(
        "SELECT sum(calls), sum(total_exec_time), sum(shared_blks_hit), sum(shared_blks_read) "
        "FROM pg_stat_statements WHERE query ILIKE '%from bench where%' "
        "AND query NOT ILIKE '%pg_stat_statements%'").fetchone()
    result.update(calls=int(calls or 0), db_ms=db_ms or 0, hits=int(hits or 0), reads=int(reads or 0))
    if result["recovery"]+result.get("close", 0) >= 10:
        result.update(ok=False, error="cleanup")
    return result


def summary(records):
    if not records or any(not r["ok"] for r in records):
        return {"status": "failed"}
    data = {"n": len(records)}
    noisy = False
    for name in ("rps", "rss", "first", "wall", "cpu", "server_cpu", "verify", "mibps", "recovery"):
        values = [r[name] for r in records]
        mid = median(values)
        mad = median(abs(v-mid) for v in values)
        data[name] = [mid, mad]
        if name in ("rps", "rss", "first") and mad > 0.1*mid:
            noisy = True
    data["sessions"] = max(r["sessions"] for r in records)
    data["calls"] = sorted({r["calls"] for r in records})
    data["status"] = "noisy" if noisy else "ok"
    data["budget"] = all(r["rss"] <= (384 if r["kind"] == "arrow_stream" else 512)
                         and r["sessions"] <= 8 and r["recovery"] < 10
                         and (r["kind"] != "arrow_stream" or r["first"] <= 1)
                         and (r["rows"] != SMALL or r["rps"] >= 100000) for r in records)
    return data


def matrix():
    for route in ("fork", "native", "upstream", "arrow_odbc", "pyodbc", "psycopg", "prepare"):
        for parts in (1, 2, 4, 8):
            for kind in ("arrow", "arrow_stream"):
                yield route, kind, SMALL, parts
        if route != "prepare":
            for kind in ("pandas", "polars"):
                yield route, kind, SMALL, 1
            yield route, "arrow_stream", LARGE, 1
    yield "polars_odbc", "polars", SMALL, 1


def study(root, smoke):
    import psutil
    seed = random.Random(SEED)
    cases = list(matrix())
    if smoke:
        cases = [case for case in cases if case[2] == SMALL and case[3] == 1]
    with fixture() as fix:
        db, cid, _, _ = fix
        manifest = dict(python=platform.python_version(), platform=platform.platform(),
                        logical=psutil.cpu_count(), physical=psutil.cpu_count(logical=False),
                        ram=psutil.virtual_memory().total, image=IMAGE, seed=SEED,
                        postgres=db.info.server_version, batch=BATCH, ddl=DDL,
                        fixture_sha256=sha256(DDL.encode()).hexdigest(),
                        code_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
                        versions={name: md.version(name) for name in (
                            "arrow-odbc", "pyodbc", "psycopg", "pyarrow", "pandas", "numpy", "polars", "psutil")},
                        plans={f"{size}-{n}": [db.execute("EXPLAIN (FORMAT JSON) "+sql).fetchone()[0]
                               for sql in queries(size, n)] for size, n in {(c[2], c[3]) for c in cases}})
        root.mkdir(exist_ok=False)
        (root/"manifest.json").write_text(json.dumps(manifest, indent=2))
        runs = defaultdict(list)
        with (root/"raw.jsonl").open("x") as out:
            blocked = set()
            for round_id in range(1 if smoke else 11):
                if round_id == 6:
                    noisy = {c[1:] for c in cases if summary(runs[c][1:])["status"] == "noisy"}
                    cases = [c for c in cases if c[1:] in noisy]
                seed.shuffle(cases)
                for case in cases:
                    if case[:2] in blocked or (runs[case] and not all(r["ok"] for r in runs[case])):
                        continue
                    route = case[0] if case[0] in ("upstream", "prepare") else "fork"
                    record = trial(fix, case, root.parent/(route+"-site"), round_id)
                    print(json.dumps(record), file=out, flush=True)
                    runs[case].append(record)
                    if not record["ok"]:
                        print(case, record["error"], flush=True)
                if round_id == 0:
                    for case in cases:
                        if case[2:] != (SMALL, 1) or not runs[case][0]["ok"]:
                            continue
                        route = case[0] if case[0] in ("upstream", "prepare") else "fork"
                        for probe in (["failure", "drop"] if case[1] == "arrow_stream" else ["failure"]):
                            rec = trial(fix, case, root.parent/(route+"-site"), 0, probe)
                            print(json.dumps(rec), file=out, flush=True)
                            if not rec["ok"]:
                                blocked.add(case[:2])
                                print(case, probe, rec["error"], flush=True)
                print("round", round_id, len(cases), flush=True)
        report = {" ".join(map(str, case)): summary(records[1:]) for case, records in runs.items()}
        (root/"summary.json").write_text(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    try:
        if sys.argv[1] == "child":
            report = child(*json.loads(sys.stdin.readline()))
            print(json.dumps(dict(report, done=now())), flush=True)
            sys.stdin.readline()
        else:
            study(Path(sys.argv[1]).resolve(), sys.argv[2:] == ["smoke"])
    except Exception as exc:
        # Never print a driver message, traceback, connection string or password.
        trace = exc.__traceback__
        while trace.tb_next and trace.tb_next.tb_frame.f_code.co_filename == __file__:
            trace = trace.tb_next
        error = str(exc) if type(exc) is ValueError and str(exc) in (
            "key", "bucket", "schema", "payload", "missing", "wheel") else type(exc).__name__
        print(json.dumps(dict(ok=False, error=error, line=trace.tb_lineno, done=now())), flush=True)
        if sys.argv[1] != "child":
            sys.exit(1)
