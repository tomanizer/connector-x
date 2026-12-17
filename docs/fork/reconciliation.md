# M1 reconciliation plan

## Frozen M0 inputs

Fetched and pruned both remotes on 17 December 2026. Origin is
[tomanizer](https://github.com/tomanizer/connector-x). Upstream is
[sfu-db](https://github.com/sfu-db/connector-x) with push URL `DISABLED`.
The original checkout was clean on main with one stash and no additional
registered worktrees. M0 used a separate worktree. The verified recovery
tags are local to the maintainer's clone. Use the full object IDs elsewhere.

| Input | Commit | Local tag |
| --- | --- | --- |
| F, origin/main before M0 (22 May) | `e21a49816d6dca97404f02fd382b659e81aba5f5` | `recovery/m0-main-20261217` |
| A, origin/claude/connector-x-audit-issues-0MppZ (17 October) | `37eb352bbdebaf2d5c70ee9ccf52581ef1c0c4bd` | `recovery/m0-audit-20261217` |
| U, upstream/main | `9d670fad3a41220224a6bfdc59f194c8a8b0a364` | — |

For each pair run `git merge-base --all LEFT RIGHT`,
`git rev-list --left-right --count LEFT...RIGHT` and
`git merge-tree --write-tree --name-only LEFT RIGHT`. The latter writes
objects without updating the index, worktree or refs. Exit 1 indicates
conflicts. Count the path list before the diagnostic messages.

| Left / right | Merge base | Unique commits left / right | Conflicting paths |
| --- | --- | --- | --- |
| F / U | `6ec222942fd0fc92b0ee300cb0d2d0529e3dc3bf` | 63 / 622 | 26 |
| F / A | F | 0 / 197 | 0, fast-forward possible at F |
| A / U | `5536c764069acd325943ac6356c1b631a8ae14e9` | 78 / 440 | 22 |

`git diff --shortstat U...F` from the common ancestor gives **92 files,
22,957 additions and 192 deletions**, including tests, CI, docs, scripts
and locks. The tip-to-tip U → F diff is 232 files, +33,296 / −23,141.
A imports 182 upstream commits through merge `3f1c0e7b53`. Only 15 commits
including that merge are unique to A against both F and U. Its 14 follow-ups
change 20 files (+1,499 / −507) relative to the merge.

**Conflicts shared by both upstream trials** (expand brace groups)

- `.github/workflows/{ci,import-test,release}.yml`, `Justfile`
- `connectorx-python/Cargo.lock`, `connectorx-python/src/{arrow,cx_read_sql}.rs`
- `connectorx/Cargo.toml`
- `connectorx/src/{arrow_batch_iter,constants,errors,get_arrow,partition,source_router,sql}.rs`
- `connectorx/src/sources/mod.rs`
- `connectorx/src/destinations/{arrow,arrowstream}/mod.rs`
- `connectorx/src/destinations/{arrow_common,arrowstream}/{arrow_assoc,typesystem}.rs`

**F / U only** adds `Cargo.lock`, `connectorx-python/Cargo.toml`,
`connectorx/tests/test_db.rs` and `docs/install.md`. Clean merges can still
break behavior. Repeat trials after M0 and each upstream refresh.

## What moved

| Manifest or lock | F | A | U |
| --- | --- | --- | --- |
| Core / Python crate version | 0.4.6-alpha.1 / same | 0.4.6 / 0.4.7-alpha.1 | 0.4.6 / 0.4.7-alpha.1 |
| Core edition, thiserror, sqlparser | 2018, 1, 0.37 | 2018, 2, 0.37 | 2021, 2, 0.64 |
| Arrow, Polars, DataFusion | 54, 0.49, 46 | 56, 0.49, 50.3 | 59, 0.55, 55.2 |
| PyO3, Criterion (core), locked ethnum | 0.27, 0.3, 1.5.2 | 0.29, 0.8, 1.5.3 | 0.29, 0.8, 1.5.3 |
| ODBC API, owning_ref, Python pprof | 25, 0.4, 0.5 | 25, 0.4, 0.5 | absent, absent, absent |

The latest [upstream release](https://github.com/sfu-db/connector-x/releases/tag/v0.4.6)
was 0.4.6 on 18 September. U is a development snapshot. Use its uv setup
and reconcile the Python floor (3.11 in U) explicitly. Review the MSSQL
driver split, two independent Cargo locks and wheel linkage. Reuse upstream
partition overflow handling [#899](https://github.com/sfu-db/connector-x/pull/899),
session setup [#1065](https://github.com/sfu-db/connector-x/pull/1065),
per-source stream factories [#1123](https://github.com/sfu-db/connector-x/pull/1123)
and shared Arrow builders [#1174](https://github.com/sfu-db/connector-x/pull/1174).
Adapt ODBC to `Option<OutResult<RecordBatch>>` instead of duplicating the
fork's `next_batch_result` bridge. Keep ODBC-specific pre-execution on
every connection and preserve per-column decimal metadata. Upstream default
decimals alone cannot guarantee this.

Track upstream [numeric precision](https://github.com/sfu-db/connector-x/issues/1146),
[pandas buffer sizing](https://github.com/sfu-db/connector-x/issues/1116)
and [GIL locking](https://github.com/sfu-db/connector-x/issues/1117).
These reports concern other paths. Keep ODBC pandas conversion via PyArrow.
Upstream [feature checks](https://github.com/sfu-db/connector-x/pull/1132)
and [lint changes](https://github.com/sfu-db/connector-x/pull/1133) are worth
retaining. Recheck open items on each sync.

## Recover selectively

The [audit report on #123](https://github.com/tomanizer/connector-x/issues/123)
claims local ASE 16 (29 + 2 route checks), Db2 11.5 (20 + 2) and PostgreSQL
ODBC (20) with no skips after fixture repairs. GitHub returned zero workflow
runs for A. These are leads for reproduction. None closes a main issue.

| Fork issue | Audit commit candidates | Port or verify |
| --- | --- | --- |
| [123](https://github.com/tomanizer/connector-x/issues/123) | `4b965621df`, `2d374d145b`, `4334490a8e`, `e2d290ad3a`, `4f1b0cea28` | Fail requested skips, source ASE environment and seed UTF-8, preserve Db2 CLP sessions, quote selectively and verify libdb2o.so on Linux. |
| [124](https://github.com/tomanizer/connector-x/issues/124) | `59ec2f65d8` | Recover owned-cell hex decoding and mixed binary/LOB regression. Verify raw bytes too. |
| [125](https://github.com/tomanizer/connector-x/issues/125) | `5e7a894d1f` | Port exact mantissa tests and conversion. Review remaining rust_decimal paths and invalid scale defaults. |
| [126](https://github.com/tomanizer/connector-x/issues/126) | `58b4e63c51`, `e566e84700` | Prevent invalid CTE collapse now in M1. Compare both plans in M2 before changing the default. The audit still defaults to union. |
| [127](https://github.com/tomanizer/connector-x/issues/127) | `4be52e8f02` | Adapt width-aware batch shrinking and overflow tests. A per-batch budget alone cannot bound process RSS. |
| [128](https://github.com/tomanizer/connector-x/issues/128) | `f9f1cee617` | Re-test Db2 suffixes, ASE TOP rejection and hint preservation under the new parser. Cover generic ODBC too. |
| [129](https://github.com/tomanizer/connector-x/issues/129) | `3f1c0e7b53`, `7fef959f17` | Superseded interim merge and partial publisher guard. Retain M0 protections. |
| [130](https://github.com/tomanizer/connector-x/issues/130) | U supersedes A | Recheck stable Polars, dependency advisories, lockfiles and Python support. |
| [131](https://github.com/tomanizer/connector-x/issues/131) | `37eb352bbd` | Defer spike cleanup and structural work pending M2. |
| [132](https://github.com/tomanizer/connector-x/issues/132) | `ad6f4597b1` | Test prepare/describe with partial driver support, fallback and execution counts before adopting. |

## Integration sequence

A direct merge preserves ancestry cheaply but mixes 26 conflicts with a
large dependency migration. Taking A first saves four conflicts while
importing unverified fixes and intermediate versions. **Use selective ports
on pinned U**, preserving both histories when integrating into main.

1. Under #129/#130 freeze the post-M0 main SHA, U and toolchains. Recheck
   recovery refs. Capture baseline failures, schemas, fixtures and resource
   traces. Build U independently. Before pushing a staging branch, neutralize
   inherited publication and automation writes, retain M0 policy and
   check workflow branch filters. Require equivalent checks explicitly on
   stacked PRs. Never use release branch names.
2. Port feature gates, common session and type policy, routing, vendor
   adapters, transports and fixtures in buildable slices. Keep ODBC API
   optional. Reconcile upstream manifests first, then regenerate both locks.
   Bring up #123 with test counts before relying on any green result.
3. Port direct table and stream paths against shared builders and fallible
   iterators. Preserve strict decoding, timeout and pre-query behavior, queue
   bounds, permit lifetime and cancellation. Address #133. Restore public
   Python URLs, default pandas, Polars and streaming together with tests.
4. Land isolated test-first fixes for #124, #125, #127 and #128. Include
   CTE safety without deciding #126 performance policy. Retain diagnostics,
   driver comparisons, database pages and benchmarks. Verify single and
   combined features, non-ODBC regressions, full builds, driver parity,
   Python consumers, wheel smoke and release safety per [operations](operations.md).
5. On a disposable branch from post-M0 main, merge the reviewed staging
   history with an explicit two-parent integration commit. Resolve against
   the verified staged tree. Account for every main-only change, review both
   parent diffs, compare trees, rerun checks and use a merge PR preserving
   ancestry. No force pushes or squash of upstream history. If main advances,
   reconcile and retest before promotion.

Before promotion, abandon a failing staging candidate and keep main intact.
After promotion, revert the integration PR by reviewed mainline revert
(check first parent), restore the previous internal wheel by digest and
rerun baseline tests. Document reverted ancestry before retrying.
For later syncs fetch monthly and on relevant releases, review dependency
and API deltas, trial-merge, remove superseded patches and submit small
validated merge PRs. Keep a per-issue record of upstream SHA and evidence.
