# ConnectorX fork guide

This is an experimental downstream of [SFU ConnectorX](https://github.com/sfu-db/connector-x).
The question for this project is whether an Arrow-oriented reader can deliver
correct, bounded extraction from enterprise ODBC systems at a sustainable
maintenance cost. [M2 results and the proposed decision](m2/results.md)
are ready for review. The fork maintainer retains the decision.

## Where to start

- To run a query, see [installation](../install.md), [API](../api.md) and the
  driver pages below. Read the limitations before trusting results.
- To validate or distribute a build, use [operations](operations.md).
- To change the code, read [AGENTS.md](https://github.com/tomanizer/connector-x/blob/main/AGENTS.md) and the
  [reconciliation plan](reconciliation.md), including the audit inventory.
- To assess value, use the [M2 evaluation protocol](evaluation.md).
  [Decisions](decisions.md) record the governing choices.

## M1 qualification and the M0 baseline

Read the [M1 qualification record](m1.md) for the tested revisions,
environment, limits and temporary advisory exceptions. The M1 fixtures
were authorised for disposable hosted Linux runners on 18 December.
[PR #149](https://github.com/tomanizer/connector-x/pull/149) promoted M1
to main at `52d98e9f33`. M2 evidence on review branches has a separate
approval boundary.

The following table describes **historical M0 behavior** before the ports.

| Route | Runtime and evidence | Limits |
| --- | --- | --- |
| [Generic ODBC](../databases/odbc.md) | `odbc://`, Linux unixODBC and psqlODBC against PostgreSQL are the automatic live target. | Other registered drivers need independent qualification. Generic SQL wrapping can alter vendor syntax. |
| [IBM Db2](../databases/db2.md) | `db2://`, IBM CLI. The October audit reports local Db2 11.5 tests after fixture and driver fixes. | Those fixes are absent at the M0 baseline. Multi-query Arrow reads collapse to one UNION ALL. Check CTEs, isolation clauses and high-precision decimals. |
| [SAP/Sybase ASE](../databases/sybase.md) | `sybase://`, FreeTDS with ASE 16 has historical local evidence. | Mixed binary and piecewise LOB reads risk returning ASCII hex. Avoid that combination. Qualify SAP SDK separately. |

Driver versions, configuration, SQL dialect and platform matter. Manager
discovery alone establishes no database compatibility. macOS and Windows
vendor paths remain unqualified. No production certification is implied.
Avoid assuming exact wide decimals or a global memory cap on any route.
Use controlled fixtures before relying on a query. See
[open risks](https://github.com/tomanizer/connector-x/issues).

## How data moves today

1. Python `ConnectionUrl` and `read_sql` select a backend. Rust
   `source_router.rs`, `partition.rs` and `sql.rs` route queries, obtain
   integer bounds and generate partitions. The dispatcher and explicit
   source-to-destination transports remain available for general paths.
2. The three feature-gated modules under `connectorx/src/sources` define
   vendor options, types and buffer policies. `odbc_common.rs` and
   `odbc_core.rs` share connection control, statement setup, metadata,
   fetching and conversions. Direct Arrow paths in `get_arrow.rs` bypass
   row-wise dispatch. Bounded-mode reads use columnar buffers. Piecewise LOB
   reads can switch the whole query to owned cells via SQLGetData.
3. Table reads accumulate batches. Streams use parallel producers, a per-read
   connection limiter, a bounded synchronous channel and a cancellation flag.
   The queue holds up to twice the active connection count, capped at four
   batches in M1 staging. Driver widths and in-flight buffers can still dominate memory.
4. The Python extension exports Arrow data. `arrow_stream` gives a PyArrow
   RecordBatchReader. `arrow` returns a table. Polars and pandas consume
   materialized Arrow on these routes, including default pandas reads.
   Consumers retaining batches or converting tables add to peak memory.

## Proposed architecture and delivery

Keep upstream routing, fallible streams and shared builders. Isolate ODBC
session setup, checked sizing, fetch and cancellation behind the existing
source boundary. Share exact conversions across borrowed and owned cells,
with vendor-specific type, decoding and SQL policies. Retain a separate
fast path only where parity and measured benefit justify it. Avoid new
backends, a separate execution engine, a public distribution or unrelated
federation and CI redesign.

| Milestone | Exit evidence |
| --- | --- |
| [M0](https://github.com/tomanizer/connector-x/milestone/1) | Recovery refs, release safeguards, triage and this plan. Runtime unchanged. |
| [M1](https://github.com/tomanizer/connector-x/milestone/2) | Reconciled history, stable builds, live fixtures, recovered correctness and resource protections. |
| [M2](https://github.com/tomanizer/connector-x/milestone/3) | Independent parity, matched comparisons and a written continue or archive decision. |
| [M3](https://github.com/tomanizer/connector-x/milestone/4) | If funded, reduce duplication in the 5,663-line core, repeated vendor policies and conversion paths under parity tests. |
| [M4](https://github.com/tomanizer/connector-x/milestone/5) | If funded, prepare independently useful patches, portable tests and downstream retirement plans. |
