# M2 qualification record

The [register](https://github.com/tomanizer/connector-x/blob/83d9c7a087/docs/fork/m2.md)
preceded timing. The M1 tree on main is `52d98e9f339f20f10a5ad3c160e9504085c41c66`.
The vendor checks used the [M1 runner restrictions](../m1.md) and original
digest pins. All data were generated from the repository fixtures. Only
disposable hosted Linux runners used IBM CLI and FreeTDS. CI-only readers
used pyodbc 5.3.0 and Arrow ODBC 10.7.1. No redistribution rights or
production qualification are implied.

## Exact results at 98d2f95418

The [case generator](https://github.com/tomanizer/connector-x/blob/98d2f954181bb9e6608943ceda84548ad45a1d95/scripts/m2/oracle.py)
defines matrix v1. Each row below passed every combination in its stated
scope. Mismatch and unexpected skip counts were both zero. Count each
PostgreSQL case once across the interpreter matrix. The total of 208
ConnectorX checks excludes the older Rust regression targets.

| Synthetic seed | Query cases | ConnectorX routes | Outputs per route | Checks | Independent clients |
| --- | ---: | --- | ---: | ---: | --- |
| [PostgreSQL](https://github.com/tomanizer/connector-x/actions/runs/50546636991/job/155966180841) | 12 | generic | 4 | 48 | Separate transport study only |
| [Db2](https://github.com/tomanizer/connector-x/actions/runs/50546636929/job/155966179500) | 9 | generic and dedicated | 4 | 72 | 9/9 each |
| [ASE](https://github.com/tomanizer/connector-x/actions/runs/50546636929/job/155966180757) | 11 | generic and dedicated | 4 | 88 | 11/11 each |

Fixture file SHA-256 at that revision

| File | SHA-256 |
| --- | --- |
| odbc_postgres.sql | `ae5bd4c87dcc6b07700a7cb9c8953527fc106c852b7d147275354e85bed4140e` |
| odbc_db2.sql | `b6d6ff175aaf0cc8279c1939e15aa2be785dc2d38112b6f5278b292f02059b36` |
| odbc_sybase.sql | `e8fb2c0a498ff5d65ca734432eee1fd97dd2d677ac5c929c4a1f1c86edb67fb2` |

The four outputs were Arrow tables, drained Arrow streams, pandas and
Polars. The vendor alternatives were pyodbc typed rows with decimal
metadata, Arrow ODBC tables and Polars via Arrow ODBC. These 60 checks
establish parity for the named fixtures only. They do not establish
streaming interoperability across every client or native SAP Open Client
or ibm_db support. Db2 stops at precision 31. Vendor strings in this shared
seed are ASCII. PostgreSQL exercises multibyte text and an adjacent LOB.
Keep M1's separate Unicode, money, malformed scale, encoding, truncation,
timestamp precision, SQL and failure controls. The extension below
checks larger values and separate offset fields. Native timezone
types and other driver versions remain outside the evidence.

Pandas 3 exposed a comparator defect for missing text. The oracle now
checks pandas missingness for the non-floating fixture. Sharing a FreeTDS
observer led to eleven pyodbc reader errors. Separating the sessions fixed
all eleven. Restricting Arrow reader text and binary buffers to 1024 bytes
avoids sizing for unbounded TEXT on these small fixtures. The complete
typed checks still apply. A forced PostgreSQL worker disconnect after the
first verified batch raised RuntimeError. On Db2 and ASE respectively,
dropping a reader released sessions within 29 and 18 ms, worker failure
recovered within 39 and 19 ms and the locked-row timeouts took 4180 and
1029 ms. Both probes observed the eight-session ceiling. Aggregate peak
RSS across the complete client matrix was 326920 and 508812 KiB. These
figures cannot isolate any one reader or certify the stream budget.

## Large objects and replacement readers, 24 December

Use the [extended register](https://github.com/tomanizer/connector-x/blob/de0c1aa81a8b450598a1a39658b24643d70803da/docs/fork/m2.md)
and [sanitised records](vendor-checks.tsv) together. The records retain
the revision, run, job, vendor, job conclusion and emitted marker. They
include failures. They contain no raw driver output or vendor timings.

Each six-position result covers adjacent binary and text values plus
NULLs, Unicode, civil time with a separate offset, early close, an
invalid query followed by a successful read, and a full drain. Require
recovery after every case. The final case verifies every byte of both
65,537-byte objects on each of 3,888 distinct keys and checks a 384 MiB
Linux process peak. Each reader runs in a separate interpreter. The
logical payload alone is over 486 MiB. Never count a missing marker or
an exceeded cap as a pass.

| Attempt | Db2 with IBM CLI | ASE with FreeTDS |
| --- | --- | --- |
| [ce81a41231](https://github.com/tomanizer/connector-x/actions/runs/51580904072) | Default descriptors caused three readers to reject the LOB cases. Three read all bytes but missed the memory limit. | Fixture setup hit SQLSTATE 24000. No extended results. |
| [749d62ba1d](https://github.com/tomanizer/connector-x/actions/runs/51582528243) | `LongDataCompat=1` enabled the previously rejected reads. Five single-cursor drains missed the cap. One marker was obscured. All six range reads passed. | Separate setup succeeded. Label differences, read errors and changed values remained. The original SQL could generate only 1,296 keys. Exclude this stream generator. |
| [74baa423a8](https://github.com/tomanizer/connector-x/actions/runs/51584120383) | With six fixed digits and `BlockLobs=0`, all six single-cursor drains still missed the cap. All six range reads passed again. | Explicit text size and the original Unicode column label enabled all four alternative readers. Both ConnectorX routes rejected large cells in piecewise mode. |
| [de0c1aa81a](https://github.com/tomanizer/connector-x/actions/runs/51585630293) | All six readers passed all six single-cursor cases and all six range cases per reader. | Six readers passed the full matrix. Two separate piecewise controls confirmed rejection. |

On the last revision the [automatic jobs](https://github.com/tomanizer/connector-x/actions/runs/51585516714)
were skipped. Use the two completed jobs on the manual dispatch of the
same SHA above. Their totals are 72 Db2 and 36 ASE checks, including
the repeated small controls in the Db2 range processes. This gives
108 successful checks, with two separate rejection controls. The same
jobs passed the original 72 and 88 ConnectorX checks, 60 independent
client checks, 22 and 29 Rust driver tests and four route comparisons.
The [PostgreSQL jobs](https://github.com/tomanizer/connector-x/actions/runs/51585516752)
executed 26 Rust tests and 48 checks per wheel on Python 3.10–3.15.
No required case was skipped in these executed suites.

The corrected SQL has an independent SQLite test for the full set of
keys and each of the 18 disjoint ranges. A range read means 18 successive
requests of 216 keys on immutable data. It cannot establish snapshot
consistency across separate connections during concurrent updates.

On [Db2](https://github.com/tomanizer/connector-x/actions/runs/51585630293/job/159438199053),
the final probe kept [`LongDataCompat=1`](https://www.ibm.com/docs/en/db2/11.5.x?topic=keywords-longdatacompat)
and `BlockLobs=0`. It added
[`MaxLOBBlockSize=4194304`](https://www.ibm.com/docs/en/db2/11.5.x?topic=keywords-maxlobblocksize)
to the connection options for every migration reader. This sets a
4 MiB response-block target. IBM CLI can still return a whole row
larger than the target. Keep the independent process memory check.
All six single cursors drained within the cap, and all range readers
also passed. These observations are conditional on the exact fixture
and driver. They establish no universal limit.

On [ASE](https://github.com/tomanizer/connector-x/actions/runs/51585630293/job/159438198496),
set [`textsize`](https://help.sap.com/docs/SAP_ASE/b65d6a040c4a4709afd93068071b2a76/aa1da089bc2b1014b6e5c8db95daef8b.html)
to 131,072 on every reader connection before querying this fixture.
Both ConnectorX paths use bounded fetches with 16 rows and a 256 KiB
fallback width for FreeTDS hex output. The Arrow ODBC and pyodbc
readers use the same session setup on Python 3.10 and 3.11. These
settings are specific to the known widths. A larger cell can still
exceed the server limit before a client observes its length.
All six readers passed all six cases. In a separate piecewise
control the dedicated path rejected an invalid SQLGetData length and
the generic path rejected an ambiguous one before yielding any values.
Both recovered their sessions. Exclude this piecewise configuration
from migration for these ASE cells. The control establishes a safe
failure, and cannot qualify a successful read.

## Partition and metadata evidence

[Db2 mode checks](https://github.com/tomanizer/connector-x/actions/runs/50544695564/job/155960142376)
at 2450bb5334 verified duplicate-preserving CTE and plain reads as tables
and streams. Fresh delayed stream consumers observed 1, 2, 4 and 8 sessions
for explicit parallel reads and one for eligible union. Default mode
reached eight with sixteen eligible queries. The mode probes enforced
30 seconds including the pause and 384 MiB each. These were operational
guards. No vendor performance ranking is released or inferred.

The [metadata change](https://github.com/tomanizer/connector-x/pull/152)
at 38f2661781 ran 27 [PostgreSQL tests](https://github.com/tomanizer/connector-x/actions/runs/50544227617/job/155958663161),
22 [Db2 tests plus two comparisons](https://github.com/tomanizer/connector-x/actions/runs/50544227615/job/155958662850)
and 29 [ASE tests plus two comparisons](https://github.com/tomanizer/connector-x/actions/runs/50544227615/job/155958662960)
with no skips. There were 16, 25 and 28 prepared metadata probes and zero
execution fallbacks. PostgreSQL sequence values changed from 2,3,5,6 to
1,2,3,4 across a two-part table and stream. The vendor counters observe
the client path. Internal server work during preparation remains unknown.

Separate PR heads passed seeded CI. Applying their patches in an isolated
worktree exposed a gate conflict, resolved on the parity branch. The joint
Rust paths passed 232 library tests and 27 live PostgreSQL tests. The
offline suites reported 60 expected unconfigured skips. Before adoption
requalify the final combined tree on approved fixtures. These results
give no assurance for an untested combination of drivers and changes.

## Dependency scope on 24 December

The fork and all four M2 changes use identical Cargo lockfiles. Compare
the fork main revision above with [upstream at 244f14fdb0](https://github.com/sfu-db/connector-x/tree/244f14fdb0df676b95ad8cb8366a62438c12d0f2)
using cargo-audit 0.23.0 and [RustSec at c08b1bba91](https://github.com/RustSec/advisory-db/tree/c08b1bba91dd3eb3d82492550e15f8bb8f4defec).
All four raw reports returned exit status 1. This comparison excludes
yank checks so that both histories see the same advisory snapshot.
The normal fork audit still runs its full checks.

| Lock | Packages | Vulnerability findings | Unsound | Unmaintained |
| --- | ---: | ---: | ---: | ---: |
| Fork core | 927 | 14 | 4 | 16 |
| Fork Python | 785 | 9 | 4 | 13 |
| Upstream core | 903 | 8 | 3 | 11 |
| Upstream Python | 744 | 1 | 2 | 9 |

Five core vulnerability findings match by package, version and advisory.
Three occur only in the inspected upstream core lock, in `quinn-proto`
and `quinn-udp`. The existing exceptions cannot be carried across a
sync. Neither revision has a clean audit.

On `x86_64-unknown-linux-gnu`, the fork's generic Rust ODBC selection
and its three-source selection each contain 157 distinct package and
version pairs on normal and build edges. Both intersect the reports
at two unmaintained notices, for chrono and fehler, and zero vulnerability
or unsound findings. The default Python graph has 653 pairs, including
all nine vulnerability findings. A package match shows inclusion in the
graph. It does not establish reachability or remove any restriction.

To reproduce, inspect both `Cargo.lock` and `connectorx-python/Cargo.lock`
at each revision with `cargo audit --no-fetch --no-yanked --json --file`
and a local copy of that RustSec revision. For the fork, extract the
first two whitespace-separated fields from each tree, remove the version
prefix `v`, deduplicate and match against each report's package name and
version. Include each distinct advisory for a matching pair.

```sh
target=x86_64-unknown-linux-gnu
for sources in 'src_odbc' 'src_odbc src_db2 src_sybase'; do
  cargo tree --locked --target "$target" -e normal,build --prefix none --format '{p}' \
    -p connectorx --no-default-features --features "$sources dst_arrow fptr"
done
cargo tree --locked --target "$target" -e normal,build --prefix none --format '{p}' \
  --manifest-path connectorx-python/Cargo.toml
```
