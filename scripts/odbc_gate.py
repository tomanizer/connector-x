"""Run one isolated Rust suite. Keep unsanitized driver output off CI logs."""
import os
import re
import subprocess
import sys

SUMMARY = re.compile(
    r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; "
    r"(\d+) measured; (\d+) filtered out"
)


def run(target, features, minimum, live):
    command = ["cargo", "test", "--locked", "-p", "connectorx", "--no-default-features",
               "--features", features, "--test", target, "--", "--nocapture", "--test-threads=1"]
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, errors="replace")
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)
    matches = SUMMARY.findall(output)
    counts = tuple(map(int, matches[0])) if len(matches) == 1 else (0,) * 5
    passed, failed, ignored, measured, filtered = counts
    skipped = result.stdout.count("CONNECTORX_SKIP:")
    line = (f"- {target} ({features}) expected >= {minimum}, passed {max(0, passed - skipped)}, "
            f"failed {failed}, ignored {ignored}, skipped {skipped}, filtered {filtered}")
    print(line)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf8") as out:
            print(line, file=out)
    if result.returncode or failed or ignored or measured or filtered or passed < minimum or (live and skipped):
        for name in re.findall(r"^\s*(test_[a-z0-9_]+)\s*$", output, re.M):
            print("Failed test", name)
        for path in re.findall(r"panicked at ((?:connectorx/)?(?:tests|src)/[a-z0-9_/]+\.rs:\d+:\d+)", output):
            print("Assertion site", path)
        for tag in ("SQLGetData", "unsupported", "timeout", "truncated", "precision",
                    "invalid", "NoTotal", "HYT00", "HY000", "22003", "22001"):
            if any(tag in line for line in output.splitlines() if "Err" in line):
                print("Diagnostic category", tag)
        raise SystemExit("ODBC coverage incomplete")


if __name__ == "__main__":
    backend, mode = sys.argv[1:]
    minimum = {"odbc": 26, "db2": 21, "sybase": 29}[backend]
    live = mode == "live"
    if mode not in ("live", "offline"):
        raise SystemExit("expected live or offline")
    features = f"src_{backend} dst_arrow fptr"
    if live:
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
