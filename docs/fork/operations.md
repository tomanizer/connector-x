# Testing and internal wheels

## What a green check means

At M0 the protected main branch requires `connector-rust (ubuntu-latest)`.
The [connector workflow](https://github.com/tomanizer/connector-x/blob/main/.github/workflows/connector-rust-ci.yml)
checks formatting, individual features, Clippy and selected integration
binaries. It also builds Db2 and ASE benches and requests a PostgreSQL
testcontainer via psqlODBC. Read uncaptured output. Missing feature checks
can exit successfully and live tests can print `CONNECTORX_SKIP` then
return success. Clippy warnings are allowed. This job omits the combined
route comparisons, core library suite and Python consumers.

The general CI and self-hosted benchmark workflows were manually disabled
at inspection. Scheduled ODBC performance was inactive. `just test-ci`
targets PostgreSQL and Polars. Manual [live runs](https://github.com/tomanizer/connector-x/blob/main/.github/workflows/odbc-live.yml)
check for secrets, but cannot guarantee every fixture ran. The Db2 driver
registration differs from the October audit. The import workflow exercises
a selected index package. A successful manager probe proves handle
allocation only. None of these certifies fork wheels.

## Staging checks

See [the M1 record](m1.md) for test floors, permissions and rollback.
The required staging job includes the locked compiler, stable, both Cargo
workspaces, advisory checks, individual and combined connector features,
psqlODBC tests and installed wheel consumers. Inspect the separate Db2
and ASE workflow for actual runs on the candidate commit before promotion.
Each vendor suite also exercises the generic route. Never count a disabled
job or an offline skip as a successful driver check.

For M1, check that the fork PR heads are trusted and isolated before setting
`CONNECTORX_VENDOR_FIXTURES_APPROVED=true`. Limit the window to authorised
runs. The jobs use read-only repository access, pinned server images,
a local wheel and synthetic rows. No production connection or repository
secret is needed. Review the numeric Python probe line and both Rust
summaries for each vendor. Restore the variable to unset after the
integration checks. A changed commit needs fresh approvals as applicable
and a repeat of the full checks before merge.

## Evidence required for promotion

Use [AGENTS.md](https://github.com/tomanizer/connector-x/blob/main/AGENTS.md) for local commands and
[driver setup](../databases/odbc.md) for environment variables.

- Capture commit, toolchains, feature flags, OS, architecture, manager,
  driver and server versions. Report expected, executed, ignored, skipped
  and failed cases per backend. Reserve skips for optional local runs.
  Require a nonempty run and zero requested skips in qualification jobs.
- Exercise individual feature gates, combined routes, library tests,
  Clippy, all-feature builds and unaffected upstream sources. Verify both
  Cargo locks. Run tests with and without database credentials separately.
- Use isolated approved fixtures for PostgreSQL, Db2 and ASE. Check setup
  and seeding, driver registration, Unicode and exact expected values before
  timing. Test failures as well as success. Track automation in
  [#123](https://github.com/tomanizer/connector-x/issues/123).
- Test public Python URLs, pre-execution, Arrow, stream, pandas and Polars
  against the built extension. Check supported CPython and dependency
  combinations on each claimed OS. The M0 metadata allows Python
  3.10+, Poetry requires 3.11–3.14, and two legacy release jobs pin
  maturin 0.14.15 despite the 1.x build requirement. Use 3.11–3.14 for
  candidate development and qualify each version before distribution.
  Pinned upstream moved development to uv and requires Python 3.11 or
  newer for development. The fork keeps the M0 Python 3.10 runtime floor
  with a separate wheel check. The disabled M0 release matrix is historical. Keep it disabled.

## Build and control an internal wheel

The fork retains upstream authorship, the `connectorx` import and package
name, and inherited version metadata. Index installs can select a different
build. Keep builds private, with no PyPI, TestPyPI or public registry upload.
Never provide publishing credentials or trusted publisher access to this
fork. The release workflow was disabled in GitHub because historical release
and prerelease refs still have upload jobs. Leave it disabled. M0 removes
the upload job from main and limits the retained build and smoke matrix
to manual dispatch with read-only contents access. Do not use public Actions
artifacts for private distribution. Guard documentation deployment and
contributor writes during sync too.

1. Use a clean reviewed commit and a fresh controlled builder. Install
   [native dependencies](../install.md), a recorded Rust toolchain, an
   isolated Python environment and an approved pinned maturin 1.x. Keep
   both Cargo locks. Install drivers separately under their own licences.
2. From the root, build locally without any publishing credentials.

   ```sh
   # For Intel macOS set MACOSX_DEPLOYMENT_TARGET per docs/install.md first.
   cd connectorx-python
   maturin build --locked --release -i python --out target/wheels
   python -m pip hash target/wheels/*.whl
   ```

3. Inspect wheel metadata, licence, ABI, dynamic linkage, contents and
   absence of secrets or bundled vendor drivers. Record the SHA-256, Git
   SHA, lock hashes, inputs, features and platform together. Reject an
   unexpected dependency or reused artifact identifier.
4. From outside the source tree in a second clean environment with approved
   dependencies, install the exact wheel by path with
   `python -m pip install --no-index --no-deps /absolute/path/to/file.whl`.
   Verify the imported path, run the manager smoke script by absolute path
   and run the live Python matrix above. Save sanitized results.
5. Only after review, promote the tested bytes to access-controlled storage
   under commit, platform and digest. Pin the approved hash at installation,
   retain the prior artifact and manifest and test rollback in a fresh
   environment. Never resolve the fork by bare package name. No distribution
   is part of M0.
