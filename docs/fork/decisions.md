# Architecture decisions

## ADR 001 — Reconcile on pinned upstream

**Accepted for planning, 17 December 2026.** Both [trial merges](reconciliation.md)
conflict across the stream contract, destinations and dependency graph.
Port a minimal feature-gated delta to a pinned upstream staging line and
preserve both histories at promotion. This costs a separate parity review
but makes superseded code visible. Reconsider if fresh trials and tests
show a smaller safe direct merge.

## ADR 002 — Keep wheels internal

**Accepted, 17 December 2026.** Public identity and versions overlap with
upstream. Keep import compatibility and build only traceable private
artifacts under the [wheel policy](operations.md). Disable the inherited
publisher across refs. A public fork would require a separately approved
identity, ownership, licence and release plan.

## ADR 003 — Gate consolidation on evidence

**Accepted, 17 December 2026.** Shared code and driver exceptions carry
ongoing cost. Require [M2 qualification and comparison](evaluation.md)
before funding simplification or preparing upstream submissions. Preserve
the option to retain just the tests and benchmarks if alternatives suffice.

## ADR 004 — Preserve the tests and pursue generic ODBC with upstream

**Proposed 19 December, revised 24 December 2026. Awaiting the fork
maintainer’s decision.** Revisit by 15 January 2027, or sooner on any
change to the advisory list or the proposed scope.

The initial recommendation was to migrate and then archive. The
[PostgreSQL results](m2/results.md) still give no performance reason to
maintain three drivers. The [vendor checks](m2/qualification.md) limit
which migrations are defensible. A third consideration changed on
22 December. An [upstream collaborator](https://github.com/sfu-db/connector-x/issues/215#issuecomment-7937529904)
asked for this implementation of generic ODBC with Arrow and pandas
and offered help adapting it to current main. That is evidence of
interest. Acceptance, maintenance and delivery remain open.

### Decision requested

1. Retain the qualification suite and measurements. Budget four engineer
   days per year for those assets as a planning estimate. Decline the
   open-ended three-driver fork estimated at 24 days per year. A small
   adapter remains an eight-day alternative only if an application needs
   one and has an owner. These are separate scenarios.
2. Approve a discussion of generic ODBC alone, with Arrow and pandas
   output, portable regressions and optional dependencies. Ask upstream
   to agree the smallest useful slice and who would maintain it. Require
   a scoped estimate and a separate go-ahead before funding a port.
   Keep Db2, ASE, packaging and fork CI outside that discussion.
3. Preserve the M1 fallback and the four M2 review branches. Require
   workload-specific evidence before moving a consumer. Retire the
   downstream code only when its users have an approved alternative
   and the maintainer explicitly authorises archival. If upstream
   declines, retain the tests and return to the migration plan.

This proposal grants no authority to contact upstream, merge, distribute,
extend exceptions or archive. Keep [M3](https://github.com/tomanizer/connector-x/issues/131)
and [M4](https://github.com/tomanizer/connector-x/issues/136) blocked
until the maintainer records a positive decision and bounds the relevant
work. Roll back through a reviewed revert of the affected change.
Preserve recovery tags, fetch-only upstream and disabled publication.
