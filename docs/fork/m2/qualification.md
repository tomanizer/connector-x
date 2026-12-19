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
timestamp precision, SQL and failure controls. Offset-bearing temporal
values, large vendor LOBs and other server versions require separate
approval of a workload before adoption.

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
