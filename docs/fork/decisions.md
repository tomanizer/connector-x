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

## ADR 004 — Retain the tests and recommend archival after migration

**Proposed on 19 December 2026, pending maintainer approval.** The fork
maintainer owns migration and the decision. Revisit by 15 January 2027
or sooner if the inputs or advisory list change. [M2 results](m2/results.md)
establish no qualifying benefit for maintaining a three-driver fork.
Do not fund M3 or M4. Preserve code, regression cases and study inputs.
The PostgreSQL transport and small vendor compatibility results justify a
migration trial. They do not establish production equivalence.

Use upstream native PostgreSQL or Arrow ODBC for the tested shapes.
Qualify an Arrow ODBC adapter on IBM CLI and FreeTDS with the same exact
fixtures. Keep pyodbc for typed controls. Permit up to five engineer days
for one migration check covering the remaining workload-specific risks.
Escalate a reproducible unmet need for a separate decision. Consider a
focused upstream contribution only by separate authority. Allow four
engineer days per year to retain regressions, or eight for a thin adapter,
against the original 24-day fork estimate. No spending is authorised here.

Keep the fork intact until migration passes, licensing is confirmed for
the intended use and the maintainer explicitly approves archival. Revert
the affected PR through review if a change regresses. Preserve the M1
tree, recovery tags and fetch-only upstream. Keep publication disabled.
