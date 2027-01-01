# IBM Db2

> **Experimental fork.** Partitioned Arrow and Arrow Stream reads use bounded parallel connections by default. Validate CTE and isolation clause semantics. Wide decimals require independent verification. See the [compatibility matrix](../fork/index.md).

## Protocol

* `binary`: ConnectorX uses the same public protocol label as other sources, but the Db2 implementation currently reads through ODBC block cursors.

## Connection String

```python
import connectorx as cx

conn = "db2://username:password@server:50000/database?driver=IBM%20DB2%20ODBC%20DRIVER"
df = cx.read_sql(conn, "select * from schema.table")
table = cx.read_sql(conn, "select * from schema.table", return_type="arrow")
```

The `driver` query parameter can be an ODBC driver name from `odbcinst.ini` or an absolute driver library path. URL-encode absolute paths:

```python
conn = "db2://db2inst1:password@127.0.0.1:50000/testdb?driver=%2Fopt%2Fibm%2Fdb2%2Fclidriver%2Flib%2Flibdb2o.so"
```

Python users can construct the same URL with `ConnectionUrl`:

```python
from connectorx import ConnectionUrl

conn = ConnectionUrl(
    backend="db2",
    username="db2inst1",
    password="password",
    server="127.0.0.1",
    port=50000,
    database="testdb",
    database_options={"driver": "IBM DB2 ODBC DRIVER"},
)
```

Set ConnectorX-only Db2 options in the same `database_options` mapping. For example, to use the opt-in piecewise LOB path while keeping the driver name explicit:

```python
conn = ConnectionUrl(
    backend="db2",
    username="db2inst1",
    password="password",
    server="127.0.0.1",
    port=50000,
    database="testdb",
    database_options={
        "driver": "IBM DB2 ODBC DRIVER",
        "lob_strategy": "piecewise",
    },
)
```

ConnectorX expands this URL into an ODBC connection string using `Driver`, `Hostname`, `Port`, `Protocol`, `Database`, `UID`, and `PWD`. `Protocol` defaults to `TCPIP`. Generated values are wrapped in ODBC braces only when required, such as when a value is empty or contains whitespace, semicolons, braces, or equals signs; embedded `}` characters are escaped inside braced values. A raw ODBC connection string starting with `Driver=`, `DSN=`, `FileDSN=`, or `Database=` is also accepted.

Additional URL query parameters are appended to the ODBC connection string, so settings such as `Security=SSL` can be passed through.

`replace_invalid_utf16=true` and `replace_invalid_utf8=true` are ConnectorX-only URL options. They are not passed to the Db2 ODBC driver. By default, ConnectorX rejects invalid UTF-16 returned through ODBC wide text buffers and invalid UTF-8 returned through narrow text buffers; use these options only when you explicitly want invalid sequences replaced with U+FFFD.

`max_connections=N`, `login_timeout_secs=N`, `query_timeout_secs=N`, and `lob_strategy=bounded|piecewise` are also ConnectorX-only URL options. `login_timeout_secs` configures the ODBC login timeout, and `query_timeout_secs` configures the statement timeout used for metadata, row-count, partition-range, and data-fetch queries. Both timeout values must be positive integers in seconds. Driver support varies, but standard ODBC timeout diagnostics are returned as typed ConnectorX timeout errors.

Db2 URL query parameter names are decoded and matched case-insensitively. Duplicate query parameter names are rejected with an error instead of using first-wins or last-wins behavior. First-class Db2 URL parameters are `db2_partition_mode`, `driver`, `protocol`, `replace_invalid_utf16`, `replace_invalid_utf8`, `max_connections`, `login_timeout_secs`, `query_timeout_secs`, `lob_strategy`, `db2_profile`, and `replication_key_columns`; other non-duplicate parameters are passed through to the Db2 ODBC driver connection string. `db2_profile` and `replication_key_columns` are ConnectorX-only planning/diagnostic options and are not passed to the Db2 ODBC driver.

## Dedicated Versus Generic ODBC Route

Use `db2://` for Db2 production reads. It uses the same direct Arrow ODBC batch fetch path as generic `odbc://`, but keeps Db2-specific behavior in the places where it matters:

* URL construction uses Db2 keywords such as `Hostname`, `Protocol`, and `Database`.
* `DB2_*` environment variables and URL options control Db2 buffer size, batch size, connection limits, timeouts, UTF-16 replacement, and unknown-type fallback without affecting other ODBC sources in the same process.
* Known IBM Db2 ODBC/CLI extension types are mapped explicitly by the Db2 route, while unknown vendor types still produce Db2-specific diagnostics and mention `DB2_TYPE_FALLBACK_TO_VARCHAR`.
* Partition count, range, and predicate queries are generated through the Db2 route policy.

Use generic `odbc://` for Db2 mainly as a comparison or troubleshooting route: for example, when you need to pass an exact raw ODBC connection string through `odbc_connect`, compare ConnectorX with another ODBC client, or isolate whether a problem is in the driver metadata versus the Db2 route policy. For supported columns reported with standard ODBC metadata, `db2://` and `odbc://` are expected to produce the same Arrow schema, row count, null counts, and values.

The route-comparison live tests can be run with both source features enabled:

```bash
DB2_URL="db2://db2inst1:YOUR_PASSWORD@127.0.0.1:50000/testdb?driver=IBM%20DB2%20ODBC%20DRIVER" \
DB2_ODBC_CONN="Driver={IBM DB2 ODBC DRIVER};Hostname=127.0.0.1;Port=50000;Protocol=TCPIP;Database=testdb;UID=db2inst1;PWD=YOUR_PASSWORD;" \
cargo test -p connectorx --no-default-features --features "src_db2 src_odbc dst_arrow fptr" --test test_odbc_route_compare -- db2
```

Set `DB2_GENERIC_ODBC_URL` instead of `DB2_ODBC_CONN` when you want the comparison to use a hand-written generic `odbc://` URL.

## Python Return Types

Db2 uses the shared ODBC-family Arrow path. The default `cx.read_sql(conn, query)` returns pandas by reading a complete Arrow table and converting it in Python, so both pandas and pyarrow must be installed. Use `return_type="arrow"` for a `pyarrow.Table`, `return_type="polars"` for Polars, `return_type="modin"` or `return_type="dask"` for wrappers around the pandas result, and `return_type="arrow_stream"` when you explicitly want a `pyarrow.RecordBatchReader`.

The lower-level row-wise pandas extension path is not supported for Db2. Keep Python calls on the public `connectorx.read_sql` wrapper so reads use the direct Arrow route.

## Driver Setup

ConnectorX links against the platform ODBC manager. The Db2 ODBC/CLI driver is a runtime dependency and is not bundled in ConnectorX wheels.

### Linux

Install `unixodbc`/`unixodbc-dev`, then install and register the IBM Data Server Driver for ODBC and CLI (`clidriver`):

```bash
sudo apt-get install unixodbc unixodbc-dev
```

### macOS

```bash
brew install unixodbc
```

Install IBM's `clidriver` separately and reference its driver name or library path in `DB2_URL`.

### Windows

Windows provides the ODBC driver manager. Install IBM Data Server Driver Package or IBM Data Server Runtime Client and reference the registered Db2 ODBC driver by name.

## Supported Types

The ODBC path currently maps these Db2 types:

* Integer: `smallint`, `integer`, `bigint`
* Floating point: `real`, `double`, `float`
* Decimal: `numeric`, `decimal`
* Boolean: ODBC `SQL_BIT` when reported by the driver
* Text: `char`, `varchar`, `clob`, `dbclob`, `graphic`, `vargraphic`, and wide-character variants when reported as standard ODBC text or wide-text metadata
* Binary: `binary`, `varbinary`, `blob`
* Date/time: `date`, `time`, `timestamp`

Db2 ODBC/CLI may report Db2-native families with IBM extension type codes instead of standard ODBC metadata. The dedicated `db2://` route recognizes the stable IBM CLI codes for `DECFLOAT`, `XML`, `GRAPHIC`, `VARGRAPHIC`, `LONG VARGRAPHIC`, `BLOB`, `CLOB`, and `DBCLOB`. Unknown vendor-specific codes are still rejected by default. Cast them in the query to a supported type when you need a specific output type, or set `DB2_TYPE_FALLBACK_TO_VARCHAR=true` to opt into the older string fallback behavior.

The initial DB2-specific policy is:

| Db2 type | ConnectorX policy |
| --- | --- |
| `DECIMAL(p,s)` / `NUMERIC(p,s)` | Arrow `Decimal128(p,s)` using the precision and scale reported by ODBC. |
| `DECFLOAT(16)` / `DECFLOAT(34)` | Arrow `LargeUtf8` when reported as IBM `SQL_DECFLOAT`. Scientific notation is preserved as Db2 text rather than coerced into fixed-scale decimal. |
| `XML` | Arrow `LargeBinary` when reported as IBM `SQL_XML`, matching the IBM CLI binary binding. Use `xmlserialize(... as varchar(n))` when text output is required. |
| `CLOB` / `DBCLOB` | Arrow `LargeUtf8` when reported as standard long text/wide long text or IBM `SQL_CLOB`/`SQL_DBCLOB`. Values use the bounded text buffer by default and the piecewise `SQLGetData` path when `lob_strategy=piecewise` is enabled for long or unknown-size metadata. |
| `BLOB` | Arrow `LargeBinary` when reported as standard long binary or IBM `SQL_BLOB`. Values use the bounded binary buffer by default and the piecewise `SQLGetData` path when `lob_strategy=piecewise` is enabled for long or unknown-size metadata. |
| `GRAPHIC` / `VARGRAPHIC` | Arrow `LargeUtf8` when reported as ODBC wide text or IBM `SQL_GRAPHIC`/`SQL_VARGRAPHIC`. |
| `ROWID` | Supported as `LargeBinary` or `LargeUtf8` only if the driver reports standard binary or text metadata. Vendor-specific `SQL_ROWID` follows the strict/fallback unknown-type policy. |

Db2 narrow text buffers are decoded as UTF-8 and wide-character buffers are decoded as UTF-16. Invalid sequences are errors by default and report source, column name, row index, and byte offset. Add `replace_invalid_utf8=true` or `replace_invalid_utf16=true` to the Db2 URL only for explicit replacement-character compatibility. Configure the Db2 CLI/ODBC driver to return narrow text as UTF-8 when selecting through non-wide character buffers.

`DB2_MAX_STR_LEN` sets a fallback buffer width used for text, binary, decimal-as-text, CLOB, DBCLOB, XML, and BLOB values on the default path. ConnectorX detects ODBC truncation indicators and returns an error asking you to raise `DB2_MAX_STR_LEN` or cast/substr the column. For Arrow table and Arrow stream reads, `lob_strategy=piecewise` or `DB2_LOB_STRATEGY=piecewise` fetches detected long or unknown-size text/binary families with `SQLGetData` instead. That path keeps a 64 MiB per-cell hard limit and may be slower; use explicit casts such as `xmlserialize(... as varchar(n))`, `substr(clob_col, ...)`, or driver-supported LOB windows when the selected value should stay bounded.

See the ODBC-family type matrix in `docs/databases/odbc.md` for the shared runtime mapping, strict unknown-type handling, fallback opt-in, and truncation behavior.

## Query Wrapping And Partitioning

For Arrow tables and streams, the default `db2_partition_mode=parallel`
retains one data query per partition, subject to `max_connections` and
the eight-session ceiling. Metadata and automatic range discovery may
issue separate queries. Use a stable snapshot. Row order across partitions
is unspecified.

Append `&db2_partition_mode=union` to a URL with existing options to request
a single UNION ALL cursor for compatible projections. A CTE or trailing
isolation clause keeps the queries separate. Single statements and the
non-Arrow dispatcher are unchanged. This option is local to ConnectorX.
Use `max_connections=1` to bound sessions even when union is ineligible.

ConnectorX generates DB2 SQL for row counts, partition min/max ranges, and partition predicates by using the shared SQL wrapper with `sqlparser`'s `GenericDialect`. The DB2 test suite covers these generated shapes:

* schema-qualified tables such as `RISK_SCHEMA.RISK_RESULTS`
* double-quoted identifiers, including mixed-case names such as `"TradeId"`
* reserved-word column names quoted with double quotes, such as `"select"`
* `DATE(...)` and `TIMESTAMP(...)` constructor expressions
* `WITH` / CTE queries
* nested derived-table wrapping for count, range, and partition predicates
* `ORDER BY` in the source query
* `FETCH FIRST n ROWS ONLY` in the source query

Queries that use DB2 syntax outside these tested shapes may still rely on ConnectorX's string-composition fallback when `sqlparser` cannot parse the source SQL. Keep partition columns projected by the source query, and prefer simple integer partition keys for partitioned extraction.

## Db2 Profiles And Replication Keys

Generic `db2://` extraction stays schema-agnostic. For Db2 deployments with known replication-key conventions, ConnectorX also has an opt-in profile parser and exported diagnostic helper layer:

* `db2_profile=qrep` or `db2_profile=qreplication` for IBM Q Replication hidden-key conventions
* `db2_profile=sailfish` or `db2_profile=idaa` for broader Sailfish/accelerator catalog discovery
* `db2_profile=row_tracking` for Db2 row modification tracking columns
* `db2_profile=netezza` for Netezza/PureData special-column diagnostics
* `replication_key_columns=COL1,COL2` to override profile discovery with explicit key column names
* `DB2_PROFILE` and `DB2_REPLICATION_KEY_COLUMNS` as environment defaults

The Q Replication profile defaults to IBM's documented hidden replication-key names, `IBMQREP_REPLKEY` and `IBMQREP_SITE`. The Sailfish profile does not assume those names by default; it searches for the Q Replication pair if present, user-observed two-column `IBMREPKEY*` conventions, Db2 row modification tracking columns (`SYSROWID`, `CREATEXID`, `DELETEXID`), and Netezza/PureData specials (`ROWID`, `DATASLICEID`, `CREATEXID`, `DELETEXID`). These options are ConnectorX-only: they are filtered out of the ODBC connection string and used by the Db2 catalog helper APIs.

The profile layer distinguishes exact enforced primary keys, enforced unique constraints, not-enforced trusted constraints, not-enforced untrusted constraints, unique indexes, and profile conventions. `SYSCAT.COLUMNS.KEYSEQ` is not treated as proof by itself; ConnectorX uses `SYSCAT.TABCONST`/`SYSCAT.KEYCOLUSE` and unique-index metadata when available. Db2 Datalake and some column-organized deployments can expose informational constraints, so non-enforced constraints are reported as planning metadata rather than guaranteed row identity.

The profile helper APIs do not run catalog queries automatically during `read_sql`, and they do not alter extraction SQL. Hidden columns are not projected by `SELECT *`. ConnectorX does not silently add them to the user's query; select them explicitly when a workload needs them for validation, incremental extraction, or partition planning. For example:

```sql
SELECT t.IBMQREP_REPLKEY, t.IBMQREP_SITE, t.*
FROM schema.table AS t
```

The diagnostic layer can recommend a numeric leading key column as a `partition_on` candidate, but composite identity still belongs to the full key. Site/discriminator columns such as `IBMQREP_SITE` are not recommended as range partition columns.

## Performance Tuning

The ODBC reader fetches rows in batches and binds primitive columns with typed ODBC buffers. Integer, floating-point, binary, temporal, and `SQL_BIT` columns avoid text conversion in the hot path. Decimal and text columns use text buffers for driver compatibility.

The defaults are tuned for throughput over small memory use:

* `DB2_BATCH_SIZE`: rows per ODBC block fetch. Defaults to `1024`. Recommended range is `1024` to `16384`; hard maximum is `65536`.
* `DB2_MAX_STR_LEN`: fallback width for ODBC text and binary buffers. Defaults to `1024`. Hard maximum is `67108864` bytes.
* `DB2_MAX_CONNECTIONS`: maximum active Db2 ODBC connections per source instance. Defaults to the partition count with a minimum of `1`. All settings are capped at eight.
* `DB2_LOGIN_TIMEOUT_SECS`: ODBC login timeout in seconds. Unset by default.
* `DB2_QUERY_TIMEOUT_SECS`: ODBC statement timeout in seconds. Unset by default.
* `DB2_LOB_STRATEGY`: `bounded` by default. Set to `piecewise` to use `SQLGetData` for detected Db2 CLOB/DBCLOB/BLOB/XML-style columns on Arrow table/stream reads.
* `DB2_TYPE_FALLBACK_TO_VARCHAR`: when `true`, map unknown or vendor-specific ODBC types to `String` instead of returning an error. Defaults to `false`.
* `DB2_PROFILE`: optional Db2 planning profile, currently `qrep`/`qreplication`, `sailfish`/`idaa`, `row_tracking`, or `netezza`.
* `DB2_REPLICATION_KEY_COLUMNS`: comma-separated replication-key column override used by the Db2 profile diagnostic layer.

`DB2_BATCH_SIZE * DB2_MAX_STR_LEN` must not exceed `268435456` bytes, a check on configured values only. The [staging allocator](../fork/m1.md) also checks resolved driver widths, indicators and terminators against a 64 MiB aggregate rowset limit. It lowers the row count or rejects an oversized row. Piecewise reads have a 64 MiB payload budget including cell allowances. Increase `DB2_BATCH_SIZE` for wide network latency or large scans. Set `max_connections=N` on the Db2 URL, or `DB2_MAX_CONNECTIONS`, when partition count is higher than the number of server connections you want ConnectorX to hold concurrently. Set `login_timeout_secs=N`, `query_timeout_secs=N`, or `lob_strategy=piecewise` on the Db2 URL for source-specific behavior, or use the matching environment variables as defaults. Increase `DB2_MAX_STR_LEN` when selected character, decimal, or binary columns can exceed the default bound; lower `DB2_BATCH_SIZE` when raising `DB2_MAX_STR_LEN` for large LOB cells.
If the ODBC driver reports truncation for a text, decimal, or binary value, ConnectorX returns an error instead of returning partial data.
Arrow stream reads use the shared ODBC bounded producer queue documented in `docs/databases/odbc.md`; tune `DB2_BATCH_SIZE` and `DB2_MAX_CONNECTIONS` together to control throughput and stream memory.

For Arrow and Arrow stream reads, `pre_execution_query` statements run on every Db2 ODBC connection before metadata discovery and before each partition fetch. Use this for session settings or temp objects needed by the main query. If automatic partition-range discovery also depends on those settings, pass an explicit `partition_range`.

## Linux qualification

The [M1 evidence](../fork/m1.md) covers IBM CLI 12.1.6 with the full
64-bit libdb2o.so client. The standalone Linux archive tested in M1
lacked that library. Timestamp results preserve microseconds. Request
a deliberate SQL conversion if higher precision cannot be represented.
The observed one-second statement timeout took more than four seconds
to report. Allow time for driver cancellation and disconnection.

## Testing And Benchmarking

Only start the local Db2 Community container after approving its licence.
Set a disposable password privately in `DB2_PASSWORD` for all three local
Docker recipes. Use letters, digits or `._~-` so it fits both the URL and
ODBC syntax. Keep it out of logs and shell history.

```bash
just start-db2-docker
```

The container uses IBM's `icr.io/db2_community/db2` image, accepts the container license with `LICENSE=accept`, creates `testdb`, persists data in the `connectorx-db2-data` Docker volume, and exposes Db2 on port `50000`. On Apple Silicon, Docker runs the `linux/amd64` image through emulation because IBM does not publish an arm64 Db2 image.

Seed the benchmark table with:

```bash
just seed-db2-docker
```

Verify that a Linux amd64 ODBC client can reach the container and read the seeded table:

```bash
just check-db2-linux-odbc
```

Run the ConnectorX Db2 integration tests inside the Db2 container with IBM's full Db2 client stack:

```bash
just test-db2-docker
```

This path uses `/opt/ibm/db2/V12.1/lib64/libdb2o.so` from the full Db2 image and sources the initialized Db2 profile before running Rust tests. On macOS arm64, the IBM `macarm64_odbc_cli` package can validate Db2 CLI connectivity, but it does not currently include the `libdb2o` library IBM documents for 64-bit unixODBC driver managers. In practice, that can surface as `SQLLEN` conversion failures in Rust ODBC clients.

A Db2 ODBC connection can be tested with:

```bash
DB2_ODBC_CONN="Driver={IBM DB2 ODBC DRIVER};Hostname=127.0.0.1;Port=50000;Protocol=TCPIP;Database=testdb;UID=db2inst1;PWD=password;" \
cargo test -p connectorx --features "src_db2 dst_arrow" --test test_db2
```

Run the ODBC benchmark with:

```bash
DB2_URL="db2://db2inst1:password@127.0.0.1:50000/testdb?driver=IBM%20DB2%20ODBC%20DRIVER" \
DB2_BENCH_QUERY="select * from cx_db2_test" \
DB2_BENCH_ROWS=10000 \
cargo bench -p connectorx --features "src_db2 dst_arrow" --bench db2_odbc
```

Compare ConnectorX `db2://`, ConnectorX generic `odbc://`, partitioned ConnectorX, and Polars `arrow-odbc` with:

```bash
DB2_URL="db2://db2inst1:password@127.0.0.1:50000/testdb?driver=IBM%20DB2%20ODBC%20DRIVER" \
DB2_ODBC_CONN="Driver={IBM DB2 ODBC DRIVER};Hostname=127.0.0.1;Port=50000;Protocol=TCPIP;Database=testdb;UID=db2inst1;PWD=password;" \
scripts/odbc_arrow_compare.py --backend db2
```

The comparison script fails by default on schema, null-count, row-count, row-hash, or value mismatches and reports timings for each route.
