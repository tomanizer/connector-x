# Reproduce the PostgreSQL transport study

Read [the M2 register](https://github.com/tomanizer/connector-x/blob/98d2f954181bb9e6608943ceda84548ad45a1d95/docs/fork/m2.md), [qualification policy](../evaluation.md)
and [internal wheel rules](../operations.md) first. Use one otherwise idle,
disposable Ubuntu 24.04 amd64 runner with Docker, unixODBC, PostgreSQL
Unicode, Python 3.11, uv, Rust 1.100.1, and the build headers in the
[fork workflow](../../../.github/workflows/m2-postgres.yml). No externally
configured services, credentials, vendor fixtures or package publication.
Keep the three commits in [study.sh](../../../scripts/m2/study.sh) available
locally. The unmodified ancestor, M1 and prepared builds use their own
locked dependencies, default features, opt-level 2 and no release LTO.
Wheel sites are separate despite matching Python package versions.

From a full clone on a disposable host, run the following from the root.

```sh
bash scripts/m2/study.sh
```

The script prints the report directory. Keep the sanitized measurements.
Dispose of the runner including its worktrees, wheels and build caches.
The workflow runs only for changes to the experiment on the same-repository
study branch. With retained trials it verifies the frozen input and artifact
hashes and recomputes the table. A new run requires a separate disposable
workspace using the pinned inputs and the command above.
Check the retained report on a host with the listed dependencies.

```sh
uv venv --python 3.11 .venv-m2
uv pip install --python .venv-m2/bin/python --only-binary :all: --no-deps -r scripts/m2/requirements.txt
.venv-m2/bin/python scripts/m2/test_compare.py
.venv-m2/bin/python scripts/m2/report.py docs/fork/m2 > /tmp/m2-review.csv
diff -u docs/fork/m2/results.csv /tmp/m2-review.csv
```

## Measurement boundaries

The manifest stores the seed SQL, its SHA-256, the experiment source hash,
versions, hardware, image digest and plans. The generated data is constant
after vacuum. Every run validates the full integer range, skew function,
payload and duplicate count. The oracle accepts signed integer widening
and regular or large UTF-8 offsets. Non-integer identifiers, NULLs and
truncated values fail. Logical width charges two four-byte source integers
plus the selected bytes, excluding framing and offsets.

A fresh worker imports its client before starting the request timer. It
opens a connection, executes the query and produces the requested output.
The Arrow ODBC, psycopg and pyodbc materialisations include construction of
Arrow and conversion to the requested DataFrame. Polars ODBC uses its
database API. ConnectorX uses the public return type. Cursor readers use
4096 where configurable. The native reader controls its own table buffers.
ODBC clients request PostgreSQL server cursors and 4096-row fetches.
Alternative partition workers use one connection apiece and a bounded
queue. ConnectorX receives the identical half-open query list. The
experiment isolates transport from automatic partition-range discovery.

Round zero is first touch on a shared server. It includes separate invalid
SQL and early-close controls before measured rounds. The database enforces
a 60-second statement deadline. The parent enforces a 180-second worker
deadline. The parent samples sessions roughly every 5 ms and observes
cleanup while the child is still alive. Very short connections can escape
sampling. Counts come from matching pg_stat_statements entries. A cursor
declaration can be counted differently from its subsequent fetches.
Server CPU is the container cgroup delta, including monitoring and setup.
RSS is the full process high-water mark including imports and native buffers.

Each JSON line retains a case or control including failed attempts.
Elapsed time includes verification and backpressure. The separate verify
time includes conversion back from DataFrames for checking. Subtracting it
does not estimate an unobserved pipelined run. Wall, first, CPU, recovery
and verification use seconds. First means time to first batch for streams
and time to complete result otherwise. RSS is MiB. The compact CSV pairs
each median with its MAD. The budget flag requires every measured trial
to meet the registered limits. A blocked case has no eligible summary.
A noisy case still exceeded the dispersion limit after the extra rounds.
Use the raw record for outliers, failed controls and observed server work.
