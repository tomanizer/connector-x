"""Run one isolated Rust suite. Keep unsanitized driver output off CI logs."""
from hashlib import sha256
import os
from pathlib import Path
import re
import subprocess
import sys

from m2.migration import observed

SUMMARY = re.compile(
    r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"(\d+) measured; (\d+) filtered out"
)


def metadata_counts(output, backend):
    """Separate the serial #132 negative probes without retaining diagnostics."""
    expected = ["dedicated", "generic"] * {"sybase": 1, "db2": 2}[backend]
    prepared = "ODBC metadata: prepared description"
    fallback = "ODBC metadata: execute fallback"
    spans = re.findall(
        r"^M2_BAD_BEGIN (dedicated|generic)\n(.*?)^M2_BAD_END \1$",
        output, re.M | re.S)
    if ([route for route, _ in spans] != expected
            or output.count("M2_BAD_") != 2 * len(expected)
            or any(s.count(prepared) + s.count(fallback) != 1 for _, s in spans)):
        raise SystemExit("Invalid metadata trace")
    targets = sum(s.count(prepared) for _, s in spans)
    retries = len(spans) - targets
    return (targets, retries, output.count(prepared) - targets,
            output.count(fallback) - retries)


def vendor_metrics(output, backend):
    pattern = (rf"^CX_VENDOR {re.escape(backend)} sessions=8 rss_kib=[0-9]+ "
               r"drop_ms=[0-9]+ worker_ms=[0-9]+ timeout_ms=[0-9]+$")
    matches = re.findall(pattern, output, re.M)
    if len(matches) != 1:
        raise SystemExit("Missing or ambiguous vendor probe result")
    return matches[0]


def require_evidence(output, backend):
    width = {"db2": 9, "sybase": 11}[backend]
    digest = sha256(Path(__file__).with_name(f"odbc_{backend}.sql").read_bytes()).hexdigest()
    summary = f"M2_V1 {backend} {digest} total={width * 8} failed=0 skipped=0"
    if [line for line in output.splitlines() if line.startswith(("M2_V1 ", "M2_FAIL "))] != [summary]:
        raise SystemExit("Missing or failed ConnectorX qualification")
    expected = [f"M2_ALT {backend} {client} " + "P"*width
                for client in ("pyodbc", "arrow_odbc", "polars_odbc")]
    if [line for line in output.splitlines() if line.startswith("M2_ALT ")] != expected:
        raise SystemExit("Missing or failed independent reader qualification")
    try:
        matrix = observed(backend, output)
    except ValueError:
        raise SystemExit("Missing or malformed migration evidence") from None
    if any(not row.endswith(" PPPPPP") for row in matrix):
        raise SystemExit("Migration qualification failed")
    if backend == "sybase":
        controls = [s for s in output.splitlines() if s.startswith("M2_GUARD ")]
        allowed = [r"M2_GUARD sybase dedicated (?:invalid|exact)",
                   r"M2_GUARD sybase generic (?:ambiguous|exact)"]
        if len(controls) != len(allowed) or not all(
                re.fullmatch(pattern, line)
                for pattern, line in zip(allowed, controls, strict=True)):
            raise SystemExit("Missing or invalid piecewise length controls")


def run(target, features, minimum, live, selected=()):
    command = ["cargo", "test", "--locked", "-p", "connectorx", "--no-default-features",
               "--features", features, "--test", target, "--", "--nocapture", "--test-threads=1"]
    if selected:
        command.extend(["--exact", *selected])
    env = os.environ.copy()
    if live:
        env["RUST_LOG"] = "connectorx::sources::odbc_core=debug"
    if target != "test_odbc_route_compare" or not live:
        env.pop("CONNECTORX_VENDOR_PYTHON", None)
    elif env.get("GITHUB_ACTIONS") == "true" and not (
            env.get("CONNECTORX_VENDOR_PYTHON") and env.get("CONNECTORX_ALT_310")):
        raise SystemExit("Hosted vendor qualification requires both installed probe interpreters")
    result = subprocess.run(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, errors="replace")
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)
    if live:
        prepared = output.count("ODBC metadata: prepared description")
        fallback = output.count("ODBC metadata: execute fallback")
        print(f"Metadata probes prepared={prepared} executed={fallback}")
    matches = SUMMARY.findall(output)
    counts = tuple(map(int, matches[0])) if len(matches) == 1 else (0,) * 5
    passed, failed, ignored, measured, filtered = counts
    skipped = result.stdout.count("CONNECTORX_SKIP:")
    line = (f"- {target} ({features}) expected >= {minimum}, passed {max(0, passed - skipped)}, "
            f"failed {failed}, ignored {ignored}, skipped {skipped}, filtered {filtered}")
    print(line)
    for record in re.findall(
            r"^M2 (?:read|value) (?:generic|dedicated|(?:rows|arrow)31[01]) [0-5] "
            r"(?:timeout|truncated|precision|unsupported|batch limit|Truncation|exceeds maximum|"
            r"(?:(?:ambiguous|invalid|inconsistent) )?"
            r"SQLGetData|22001|22003|HYT00|HY000|"
            r"schema|labels|sequence|timestamp|key|value|incomplete|batch|silent error)$|"
            r"^M2_(?:MIG|RANGE) (?:db2|sybase) (?:generic|dedicated|(?:rows|arrow)31[01]) [PRSVLB]{6}$|"
            r"^M2_GUARD sybase (?:generic|dedicated) (?:ambiguous|invalid|exact)$|"
            r"M2_ALT (?:db2|sybase) (?:pyodbc|arrow_odbc|polars_odbc) [PRSV]{9,11}$|"
            r"M2_(?:V1 (?:db2|sybase) [0-9a-f]{64} total=\d+ failed=\d+ skipped=0|"
            r"FAIL (?:db2|sybase) (?:generic|dedicated) (?:ordered|empty|skew|d-?\d+) "
            r"(?:arrow|arrow_stream|polars|pandas) (?:schema|labels|timestamp|sequence|multiplicity|read))$",
            output, re.M):
        print(record)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf8") as out:
            print(line, file=out)
    if result.returncode or failed or ignored or measured or (filtered and not selected) or passed < minimum or (live and skipped):
        for name in re.findall(r"^\s*(test_[a-z0-9_]+)\s*$", output, re.M):
            print("Failed test", name)
        for path in re.findall(r"panicked at ((?:connectorx/)?(?:tests|src)/[a-z0-9_/]+\.rs:\d+:\d+)", output):
            print("Assertion site", path)
        for state in re.findall(r"Observer SQLSTATE [A-Z0-9]{5}", output):
            print(state)
        for precision in set(re.findall(r"unsupported temporal precision (-?[0-9]+)", output)):
            print("Unsupported timestamp/time digits", precision)
        for code in re.findall(r"readiness SQLSTATE [A-Z0-9]{5} native -?[0-9]+", output):
            print(code)
        for line in re.findall(
                r"^M2 site (?:fixture|worker|dedicated|generic|(?:rows|arrow)31[01]) [0-9]+$",
                output, re.M):
            print(line)
        for line in re.findall(r"Vendor probe failed at line (\d+)", output):
            print("Vendor probe line", line)
        for line in re.findall(r"ASE fixture batch ending at line (\d+) failed", output):
            print("ASE fixture line", line)
        for tag in ("SQLGetData", "unsupported", "timeout", "truncated", "precision",
                    "invalid", "NoTotal", "HYT00", "HY000", "22003", "22001"):
            if any(tag in line for line in output.splitlines() if "Err" in line):
                print("Diagnostic category", tag)
        raise SystemExit("ODBC coverage incomplete")
    if env.get("CONNECTORX_VENDOR_PYTHON"):
        backend = "db2" if "src_db2" in features else "sybase"
        require_evidence(output, backend)
        p, f, other_p, other_f = metadata_counts(output, backend)
        print(f"M2_TRACE {backend} invalid_prepared={p} invalid_fallback={f} "
              f"other_prepared={other_p} other_fallback={other_f}")
        metrics = vendor_metrics(output, backend)
        print(metrics)
        if "GITHUB_STEP_SUMMARY" in os.environ:
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf8") as out:
                print(metrics, file=out)


if __name__ == "__main__":
    backend, mode = sys.argv[1:]
    floors = {"odbc": 27, "db2": 22, "sybase": 29}
    if (backend, mode) == ("combined", "offline"):
        features = "src_odbc src_db2 src_sybase dst_arrow fptr"
        for name, floor in floors.items():
            run("test_" + name, features, floor, False)
        run("test_odbc_route_compare", features, 4, False)
        raise SystemExit(0)
    minimum = floors[backend]
    live = mode == "live"
    if mode == "configured":
        # Only request operations for which a connection is explicitly supplied.
        raw = "ODBC_CONN" if backend == "odbc" else backend.upper() + "_ODBC_CONN"
        if not os.environ.get("ODBC_EXPECTED_ROWS"):
            os.environ.pop("ODBC_EXPECTED_ROWS", None)
        selected = []
        if os.environ.get(raw):
            selected.append("test_odbc_arrow_route_with_raw_conn" if backend == "odbc"
                            else f"test_{backend}_arrow_basic_types")
        if os.environ.get(backend.upper() + "_URL"):
            selected.append(f"test_{backend}_get_arrow_route")
        if not selected:
            raise SystemExit("No configured fixture")
        os.environ["CONNECTORX_FAIL_ON_SKIP"] = "1"
        run("test_" + backend, f"src_{backend} dst_arrow fptr", len(selected), True, selected)
        raise SystemExit(0)
    if mode not in ("live", "offline"):
        raise SystemExit("expected live, configured or offline")
    features = f"src_{backend} dst_arrow fptr"
    if live:
        if backend != "odbc" and (os.environ.get(backend.upper() + "_URL")
                                  or os.environ.get(backend.upper() + "_ODBC_CONN")):
            raise SystemExit("Seeded qualification must create its own disposable fixture")
        os.environ[f"CONNECTORX_{backend.upper()}_TESTCONTAINER"] = "1"
        os.environ["CONNECTORX_FAIL_ON_SKIP"] = "1"
        if backend != "odbc":
            features += " src_odbc"
    if backend == "sybase" and not live:
        # The Unicode parity case needs both src_sybase and src_odbc.
        minimum -= 1
    run("test_" + backend, features, minimum, live)
    if live and backend != "odbc":
        run("test_odbc_route_compare", features, 2, True)
