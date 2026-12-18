"""Reject unknown, changed or expired RustSec findings on either workspace."""
import datetime
import json
import subprocess
from pathlib import Path

# Fork maintainer, #130. Re-evaluate on sync or by the expiry, whichever is first.
EXPIRY = datetime.date(2027, 1, 17)
# Each exception applies only to staging with synthetic fixtures. No distribution.
COMMON = {
    # Maintenance notices without a fixed version, inherited macro/time and test stacks.
    "ansi_term@0.12.1": "2021-0139",
    "chrono@0.4.45": "2026-0543",
    "chrono-tz@0.10.4": "2026-0555",
    "chrono-tz@0.8.6": "2026-0555",
    "chrono-tz-build@0.2.1": "2026-0559",
    "encoding@0.2.33": "2021-0153",
    "fehler@1.0.0": "2023-0067",
    "humantime@2.4.0": "2026-0542",
    "instant@0.1.13": "2024-0384",
    "paste@1.0.15": "2024-0436",
    "proc-macro-error2@2.0.1": "2026-0173",
    "rustls-pemfile@1.0.4": "2025-0134",
    # Legacy terminal detection, no fix. Restrict qualification to Linux CI.
    "atty@0.2.14": "2024-0375 2021-0145",
    # Legacy HTTP clients need a coordinated TLS upgrade. Exclude remote HTTPS
    # sources, untrusted peers and TLS session logging from fixture runs.
    "h2@0.3.27": "2026-0258",
    "rustls@0.21.12": "2026-0346 2026-0349",
    "rustls-webpki@0.101.7": "2026-0098 2026-0099 2026-0104 2026-0382",
    "webpki-roots@0.25.4": "2026-0381",
    # Pinned through rusqlite and the pool. Only locally generated databases.
    "libsqlite3-sys@0.35.0": "2026-0459",
    # Legacy cache and RNG consumers. Exclude MySQL and custom logging.
    "lru@0.12.5": "2026-0002 2026-0253",
    "rand@0.7.3": "2026-0097",
}


# These findings were absent from the Python lock at the 18 December review.
# Restrict them to the core graph and block a new exposure in the wheel.
CORE_ONLY = {
    "astral-tokio-tar@0.6.4": "2026-0440",
    "bincode@2.0.1": "2025-0141",
    "pin-utils@0.1.0": "2026-0441",
    "crypto-bigint@0.5.5": "2026-0387",
    "quick-xml@0.26.0": "2026-0194 2026-0195",
    "quick-xml@0.39.4": "2026-0194 2026-0195",
}


def check(lock):
    exceptions = COMMON | CORE_ONLY if lock == Path("Cargo.lock") else COMMON
    proc = subprocess.run(["cargo", "audit", "--json", "--file", str(lock)],
                          stdout=subprocess.PIPE, check=False)
    report = json.loads(proc.stdout)
    issues = report["vulnerabilities"]["list"]
    if proc.returncode != 0 and (proc.returncode != 1 or not issues):
        raise RuntimeError(f"audit failed for {lock}")
    findings = issues + [w for group in report["warnings"].values() for w in group]
    ok = True
    for item in findings:
        package = item["package"]
        key = f'{package["name"]}@{package["version"]}'
        advisory = (item.get("advisory") or {}).get("id")
        allowed = advisory in {"RUSTSEC-" + i for i in exceptions.get(key, "").split()}
        print(lock, key, advisory or item.get("kind"), "excepted" if allowed else "BLOCK")
        ok &= allowed
    print(lock, report["lockfile"]["dependency-count"], "packages checked")
    return ok


if __name__ == "__main__":
    if datetime.datetime.now(datetime.timezone.utc).date() >= EXPIRY:
        raise SystemExit("Review expired RustSec exceptions in #130")
    results = [check(lock) for lock in (Path("Cargo.lock"), Path("connectorx-python/Cargo.lock"))]
    raise SystemExit(0 if all(results) else 1)
