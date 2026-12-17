# Working on the ConnectorX fork

Start with the [fork guide](docs/fork/index.md), [developer guide](CONTRIBUTING.md)
and [.github/copilot-instructions.md](.github/copilot-instructions.md).
Check the issue and milestone before changing scope. M3 and M4 depend on M2.

## Keep the downstream patch small

- Inspect status, worktrees, stashes and remotes. Fetch origin and upstream
  without changing published history. Keep upstream fetch-only. Use a temporary
  worktree and a focused branch from current origin/main or the agreed staging
  base. Preserve unrelated work, recovery tags and remote branches.
- Trace the matching upstream source, router, partitioning, dispatcher,
  transport, Arrow destination and Python boundary first. Reuse upstream
  facilities. Explain any new fast path and measure its cost. Keep sources,
  drivers and dependencies optional. Check both Cargo workspaces and locks.
- Preserve low-copy paths. Avoid per-cell allocations, global fetch locks,
  duplicate metadata queries and unconditional profiling dependencies.
  Check licensing and platform support before adding drivers or crates.

## Data and resource contracts

- Round-trip decimals at declared precision and scale. Reject overflow,
  inexact rescaling and unsupported metadata. Never route exact values through
  a float. Check full binary, temporal, Unicode and NULL values. Reject
  truncation and ambiguous lengths. Unsupported types and invalid encoding
  must fail clearly unless an explicit, tested conversion was requested.
- Preserve vendor SQL semantics across metadata, count, range and partition
  queries. Test CTEs, hints, suffixes, quoting and edge bounds. Reject unsafe
  rewrites. Escape URL and ODBC values with structured helpers. Never put
  credentials, connection strings or customer data in logs or fixtures.
- Budget actual driver widths, buffers, queued batches, workers and connections.
  Use checked arithmetic, timeouts and backpressure. Propagate failures to
  Rust and Python consumers. A failed producer must never resemble normal EOF.
  Test early drop, cancellation and cleanup under slow or disconnected clients.

## Validate the changed path

Run from the repository root with Rust tooling and ODBC development libraries.
For each affected source, repeat the focused commands with its feature alone
and with the combined set. Run relevant unit and integration targets together.

```sh
cargo fmt --all -- --check
cargo fmt --manifest-path connectorx-python/Cargo.toml -- --check
features="src_odbc src_db2 src_sybase dst_arrow fptr"
cargo check --locked -p connectorx --no-default-features --features "$features"
cargo clippy --locked -p connectorx --no-default-features --features "$features"
cargo test --locked -p connectorx --no-default-features --features "$features" \
  --lib --test test_odbc --test test_db2 --test test_sybase \
  --test test_odbc_route_compare -- --nocapture --test-threads=1
python3 scripts/odbc_runtime_smoke.py
```

- Add a failing regression first. Units must work offline with cached
  dependencies. Count `CONNECTORX_SKIP` in uncaptured output. Report skipped
  cases separately. Require actual seeded live tests for driver claims, including
  generic versus dedicated and table versus stream. See the
  [coverage policy](docs/fork/operations.md). Never use production data.
- For Python, follow [installation](docs/install.md), then use
  `just bootstrap-python` and `just test-python -k test_connection_url` for
  the URL subset. Also exercise changed behavior through public `read_sql`,
  including pandas, Polars and partial stream consumption. Preserve signatures,
  defaults, optional imports and supported interpreter versions. Recheck
  recipes and version bounds after upstream sync.
- Include reproducible before/after [measurements](docs/fork/evaluation.md)
  for performance changes. Run broader shared-path tests for changes outside
  source gates. Report unavailable checks, toolchain and pre-existing warnings.

## Delivery

Link a small PR to its issue. Record provenance, test evidence, risks and
rollback. Update relevant database, API and fork docs in the same PR. Monitor
required Ubuntu CI and resolve verified review threads. Check macOS and
Windows for platform changes and upstream candidates. Push only to origin.
Keep release automation disabled and follow the [internal wheel
policy](docs/fork/operations.md). Never publish as upstream or include
vendor binaries, secrets or sensitive benchmark data.
