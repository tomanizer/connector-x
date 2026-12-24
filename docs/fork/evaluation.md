# M2 continuation decision

[Qualification](https://github.com/tomanizer/connector-x/issues/134) precedes
[comparison and decision](https://github.com/tomanizer/connector-x/issues/135).
See the [M2 register](m2.md) for the frozen cases and limits.
Start with M1's pinned builds and [existing workloads](../benchmarks.md).
The current DataFrame runner filters failed routes in `compare_group` and
checks row and column counts, names and null counts. A sampled hash and a
fastest run are diagnostics. Neither proves parity or representative speed.

## 1. Freeze the workload and prove the result

- Pre-register required database, driver and consumer combinations, fixture
  seed, snapshot, query text, output contract, resource ceilings, latency
  targets and meaningful improvement margins. Include named owners and
  maintenance cost. Use a read-only, repeatable snapshot across connections
  or quiescent fixtures. Separate cold and warm runs.
- Construct expected typed rows independently from the seed. Compare every
  value, type, null bitmap and decimal precision, scale and mantissa.
  Include signed 28/29/31/38-digit boundaries, money, invalid scales, empty
  results, NULLs, Unicode and malformed encoding, binary adjacent to LOBs,
  long text, temporal offsets, skew and partition boundaries. Explicitly
  specify any allowed float tolerance. Never normalize via lossy casts.
- For ordered results compare sequences. Otherwise externally sort canonical
  typed rows and compare multiplicity, including deliberately duplicated
  keys. Check the union of all partitions and batches for missing or repeated
  rows. Cross-check generic and dedicated Arrow tables, fully drained streams,
  Polars and pandas with the independent result.
- Inject unsupported types, truncation, invalid SQL, login failure, timeouts,
  mid-read disconnects, slow consumers and early reader close. Verify visible
  errors, no silent partial success, bounded memory and sessions, and resource
  recovery. Fail qualification on missing evidence, skipped required cases
  or unexplained differences. Record unsupported routes and reasons.

## 2. Compare equivalent work

Use Arrow ODBC (`arrow-odbc` directly and via Polars), pyodbc with matched
fetch sizes and conversion costs, and available native clients such as
psycopg for PostgreSQL, ibm_db for Db2 and SAP Open Client for ASE where
licensed. Include unmodified upstream where applicable. Distinguish driver
and client differences. Label unavailable baselines and qualify each route.
Compare streams to streams and complete DataFrames to equivalent DataFrames.

Use the same host, server snapshot, network, security settings and SQL.
Record versions, image digests, hardware, batch size, row width, cache
state, connection limits and query plans. Sweep 1, 2, 4 and 8 partitions
within approved limits, including skew, Db2 union versus parallel, and
prepare versus execute metadata. Measure actual queries and peak sessions.
Use a fresh process per trial, randomize route order, record warmups and
run at least five measured repetitions per case. Report median, dispersion,
outliers and failures. Rerun noisy comparisons.

Measure wall time from request to first usable batch and complete drain,
rows and logical bytes per second, peak process RSS including native
buffers, CPU, server load, and cleanup latency. Include conversion and
consumer time separately. Test datasets larger than the stream memory
budget. Persist sanitized commands, manifests, fixture checksums, raw
samples and correctness reports. Never average a failed route away.

## 3. Decide before spending on M3 or M4

For each required workload record parity, best viable alternative,
measured margin versus run variability, budget compliance, operational
gaps and annual maintenance estimate. Continue only for qualified paths
with a named owner and a material, repeatable benefit. Examples include
meeting a throughput or RSS budget alternatives miss, unique enterprise
driver compatibility, demonstrably better recovery or bounded streaming,
or credible upstream adoption that reduces long-term cost. Require
evidence for each claim. A sample speedup alone is insufficient.

If evidence is incomplete, keep later milestones blocked and define a
bounded retest. If alternatives meet the needs at lower total cost,
recommend archiving the fork. Retain reusable fixtures, tests, benchmarks,
results and migration instructions, identify replacement routes, and seek
a separate decision before archiving. Record the decision, owner, date,
exceptions and next review in the issue and a new decision record.
