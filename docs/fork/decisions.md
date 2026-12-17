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
