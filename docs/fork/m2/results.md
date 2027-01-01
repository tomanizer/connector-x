# M2 decision evidence, updated 24 December 2026

**Recommend retaining the tests and discussing generic ODBC with
upstream.** Keep the full fork available during migration. The
maintainer owns the [decision in ADR 004](../decisions.md)
and should review it by 15 January 2027. M3 and M4 remain blocked.

The maximum measured fork throughput lead over
the fastest eligible external alternative was 1.13% (native pandas).
The lowest fork RSS was still at least 8% above the leanest eligible
alternative at matching output, size and partition count. Neither
performance metric reached the registered 20% threshold. These comparisons
exclude failed budgets and persistently noisy alternatives.

## Does the ODBC implementation itself win?

No PostgreSQL comparison reached the registered threshold. Replaying
the [matched margins](margins.csv) on 24 December puts the 1.13% lead
on native PostgreSQL to pandas, inside the 3.17% variation threshold.
The ODBC code did not contribute to that result.

A second analysis restricts both sides to ODBC. Across 11 matches by
output, size and partition count, the best eligible fork ODBC rate
was 1.06% to 5.65% below the fastest eligible ODBC alternative. Its
lowest peak memory was 12.93% to 20.13% above the leanest one. These
are descriptive comparisons on the same retained data. Small margins
can be inside the observed variation. They do not rank vendor databases.

## What changed after the study

On 22 December an [upstream collaborator](https://github.com/sfu-db/connector-x/issues/215#issuecomment-7937529904)
invited a generic ODBC contribution with Arrow and pandas output, separate
from Db2 and ASE. This is a reason to explore shared maintenance. It
leaves the performance conclusion unchanged.

At the 24 December check, [upstream main](https://github.com/sfu-db/connector-x/tree/244f14fdb0df676b95ad8cb8366a62438c12d0f2)
had 244 commits outside the fork main history. The fork had 140 outside
upstream. Generic ODBC was still absent upstream. The nine source,
shared, SQL and transport files for generic ODBC alone account for
7,738 added lines in M1 relative to the common base. This includes
shared vendor machinery and tests, and excludes changes to dispatch,
the Python boundary and dependencies. Sending that entire delta would
burden reviewers with unrelated work.

The upstream [Python entry point](https://github.com/sfu-db/connector-x/blob/244f14fdb0df676b95ad8cb8366a62438c12d0f2/connectorx-python/connectorx/__init__.py)
now supports source options, Arrow C streams and a Polars capsule path.
Routing, partitioning and the dispatcher have also moved. Any future
port should start from a fresh upstream revision. Prove exact declared
decimal scales, binary values, NULLs and failure propagation on the
public Arrow and pandas paths. Keep the feature optional and show that
existing non-ODBC wheels and streams still work. The December study
compared the pinned ancestor, so it cannot rank the newer upstream code.

### Disposition of the M2 changes

| Review | Value to retain | Recommendation |
| --- | --- | --- |
| [#150](https://github.com/tomanizer/connector-x/pull/150) | Independent typed oracle, negative controls and bounded reads | Preserve as qualification evidence, including failed cases. |
| [#152](https://github.com/tomanizer/connector-x/pull/152) | Avoid executing a first partition merely to discover its schema | Keep the execution-count regression and prepare fallback. Assess the fix on any future generic path. |
| [#151](https://github.com/tomanizer/connector-x/pull/151) | Db2 parallel sessions and explicit union mode | Keep separate. Change the default only for an approved Db2 workload with connection headroom. |
| [#153](https://github.com/tomanizer/connector-x/pull/153) | Reproducible measurements and decision | Review with #150. Preserve the raw inputs even on retirement. |

## Scope and evidence

[Hosted study](https://github.com/tomanizer/connector-x/actions/runs/50545491720/job/155962619021)
at `1c686e3f0a` used one disposable Linux host with four logical CPUs,
16 GB RAM, PostgreSQL 16.16 and psqlODBC 16.00. The [build record](build.txt)
includes material input and wheel hashes. The [manifest](manifest.json)
includes query plans and library versions. The original synthetic artifact
ZIP SHA-256 was `77caa16407b0b171576031931a3d5a11f132229f8204901e56427632db77941f`.
See [reproduction instructions](reproduce.md) and [vendor qualification](qualification.md).

The [raw trial file](raw.jsonl) retains all 519 records. All 75 first-touch
reads passed the full-value oracle before measurement. All 410 measured
reads passed again. Each case had five measured runs. Seven eight-way
streams received five more after excessive dispersion. The full
[results table](results.csv) includes time to first output, full drain,
RSS, CPU, sampled sessions, database calls and MAD. Of 75 cases, 71 met
all budgets. Four pyodbc cases missed the minimum throughput at four or
eight partitions. Eight-way pyodbc and fork-native streams remained noisy.

Each trial measures the full consumer path including validation. Comparing
the output classes directly would be misleading. For example the Arrow
ODBC single table spent a median 150 ms of 274 ms in verification, which
includes first use of Python conversion libraries. Compare within a class.
The in-process CPU and server CPU columns are cumulative seconds. Session
counts are sampled. A single runner is insufficient to forecast production
latency or capacity.

## Workload decisions

The small workload has 65,536 rows. Rates are median thousands of rows/s
± median absolute deviation for one reader. Memory is median process peak
MiB. The ODBC fork column uses the M1 tree. Upstream is the unmodified
M1 ancestor. The prepared variant covers small Arrow cases only.

| Output | ODBC fork, rate / RSS | Upstream native, rate / RSS | Arrow ODBC, rate / RSS | Preferred starting point |
| --- | ---: | ---: | ---: | --- |
| Arrow table | 234.9 ± 0.6 / 200 | 259.2 ± 1.0 / 205 | 238.9 ± 0.8 / 175 | Upstream for speed, Arrow ODBC for memory |
| Drained stream | 247.6 ± 0.6 / 198 | 339.2 ± 2.7 / 199 | 254.0 ± 0.6 / 165 | Upstream, first batch 14.4 ms versus 41.5 ms on fork ODBC |
| pandas | 451.8 ± 3.7 / 202 | 469.4 ± 3.4 / 226 | 459.6 ± 0.9 / 172 | Arrow ODBC plus conversion for lower RSS |
| Polars | 228.6 ± 0.6 / 260 | 250.7 ± 4.1 / 258 | 240.3 ± 1.4 / 231 | Polars via ODBC for simplicity, 237.4 ± 1.1 / 231 |

Single-reader psycopg and pyodbc streams delivered 226.6 and 186.7
thousand rows/s at 171 and 164 MiB. Both met this budget. The upstream
native table peaked at two partitions (298.3 thousand rows/s).
For streams, the matched 1/2/4/8-partition sweep produced the following.

| Route | 1 | 2 | 4 | 8 |
| --- | ---: | ---: | ---: | ---: |
| M1 ODBC | 247.6 | 266.7 | 265.8 | 239.7 |
| Prepared ODBC | 250.9 | 279.2 | 274.9 | 248.8 |
| Upstream native | 339.2 | 330.1 | 309.9 | 287.8 |
| Fork native | 338.2 | 323.0 | 303.4 | 288.3 |
| Arrow ODBC | 254.0 | 295.5 | 290.3 | 251.4 |
| psycopg | 226.6 | 263.0 | 257.9 | 235.2 |
| pyodbc | 186.7 | 192.1 | 68.8 | 38.3 |

All stream routes used up to the corresponding 1/2/4/8 sessions. Select
one upstream stream or two ODBC readers here. Eight increased resource
use without a sustained gain. Preparation reduced matching stream SQL
calls from 2/3/5/9 to 1/2/4/8. Four-way time to first batch fell from
59.5 to 52.2 ms. This is useful for expensive queries but does not
independently justify the fork.

The large single stream carried 516 MiB logical data against a 384 MiB
process ceiling. All readers met it. Prefer Arrow ODBC for throughput or
psycopg for a low-overhead native cursor. CPU columns include conversion
and the database observer respectively.

| Client | MiB/s | First ms | RSS MiB | Client CPU s | Server CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| M1 ODBC | 86.8 | 135.9 | 227 | 1.87 | 5.25 |
| Fork native | 83.4 | 57.7 | 208 | 1.71 | 6.34 |
| Upstream native | 83.8 | 55.9 | 215 | 1.73 | 6.32 |
| Arrow ODBC | 88.0 | 80.5 | 207 | 1.79 | 5.18 |
| psycopg | 85.5 | 199.3 | 196 | 1.41 | 5.38 |
| pyodbc | 65.7 | 223.2 | 190 | 3.52 | 5.24 |

All 27 invalid-query probes surfaced errors. Seven partial-read controls
closed and recovered in at most 93 ms with the worker process still alive.
The largest recorded stream RSS was below 234 MiB. An earlier local
buffered ODBC pilot raised RuntimeError on the large stream under build
load, and pyodbc rejected the connection timeout setting. Those pilots
informed the matched cursor and server timeout settings. The hosted results
apply only to those settings. No buffered-mode speed claim is supported.

## Migration, residual risks and rollback

The [large-object retest](qualification.md) found a viable configuration
for both external clients on Python 3.10 and 3.11. On Db2 a 4 MiB driver
response-block setting brought all six single-cursor reads under the
384 MiB process cap on this fixture. On ASE use explicit session text
size and bounded reads. Both piecewise ConnectorX paths rejected these
large cells. No driver advantage emerged that justifies permanent
maintenance of the two dedicated routes for the tested shapes.

1. Preserve the current M1 checkout, hashes and both recovery tags. Test
   an isolated adapter using the pinned upstream PostgreSQL path or Arrow
   ODBC. The upstream wheel requires Python 3.11 or later. Keep 3.10 users
   on their approved client until the application passes its own check.
2. Start a vendor trial with Arrow ODBC for Arrow output. Use pyodbc
   as a typed row control. Repeat the independent oracle with the actual
   replacement consumer on approved disposable runners. Exercise longer
   values, native timezone types where supported, encoding errors,
   disconnect during a read and concurrent updates. Require zero skips
   and no unexplained differences. Retest with representative synthetic
   widths and network conditions. No licensed vendor speed comparison or
   native vendor SDK claim is made here.
3. Keep the previous approved client selectable until the replacement
   passes. On any discrepancy stop the trial, revert the client selection
   and retain the failed synthetic case. Use reviewed revert PRs for any
   subsequently merged changes. Never reset published history.
4. Review exceptions again by 15 January 2027. The 24 December check with
   cargo-audit 0.23.0 and RustSec `c08b1bba91dd3eb3d82492550e15f8bb8f4defec`
   reported 14 vulnerability findings, four unsound and 16 unmaintained
   findings in core and 9, 4 and 13 in Python. Both raw audits returned
   failure. All 34 core and 26 Python
   findings matched existing version-specific exceptions on the unchanged
   locks. No new exceptions were granted. The [M1 restrictions](../m1.md)
   still apply to isolated synthetic development tests only. There is no
   distribution, external deployment or expiry extension. Retain the
   third-party ASE image provenance caveat and separate licence review.
