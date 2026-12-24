# ODBC

ODBC lets ConnectorX read through an installed database driver. It is an
opt-in build. The standard Python wheel does not link an ODBC driver manager.

## Build

Install a driver manager and a database driver of the same architecture as
your application. For example, on Ubuntu install `unixodbc-dev` and
`odbc-postgresql`. On macOS install `unixodbc` and make its library directory
visible to the linker. Windows provides the ODBC driver manager. ConnectorX
does not bundle drivers.

From a source checkout, build the Python extension with the extra feature.

```sh
cd connectorx-python
uv sync --frozen
uv run maturin develop --uv --release --locked --features odbc
```

Rust users can enable `src_odbc` and `dst_arrow` with the default `fptr`
dispatcher. These features are separate from the Python `odbc` flag.

## Connect and read

Use a data source name (DSN) configured in the driver manager, or specify the
registered driver name, server and database. Pass credentials separately to
`ConnectionUrl` so it can escape each component.

```python
import os
import connectorx as cx

dsn = cx.ConnectionUrl(backend="odbc", dsn="Warehouse")
conn = cx.ConnectionUrl(
    backend="odbc",
    driver="PostgreSQL Unicode",
    server="localhost",
    port=5432,
    database="warehouse",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    database_options={"max_connections": "2", "query_timeout_secs": "30"},
)

sql = "SELECT id, amount FROM sales"
frame = cx.read_sql(dsn, sql, index_col="id")
table = cx.read_sql(conn, sql, return_type="arrow")
with cx.read_sql(conn, sql, return_type="arrow_stream", batch_size=1024) as reader:
    for batch in reader:
        print(batch.num_rows)
```

`odbc:///?dsn=Warehouse` and the raw driver-manager string `DSN=Warehouse;`
are also valid. Raw strings must start with `Driver=`, `DSN=`, `FileDSN=` or
`Database=`. To combine one with ConnectorX options, use a URL with a
percent-encoded `odbc_connect` parameter instead of a driver or DSN. Do not
log connection strings. Use only trusted driver names, paths and attributes.

- `read_sql` returns pandas by default. This route converts the typed Arrow
  result once and requires PyArrow. `read_sql_pandas` uses the same route.
- Arrow tables, PyArrow record batch readers, `arrow_c_stream` and Polars
  use the existing Arrow interfaces. The first cursor supplies the schema
  and its data. Each partition executes its data query once. A failed
  producer raises an error during iteration.
- Use the default `binary` protocol. ODBC has no single SQL dialect, so
  `params` is unavailable. Use fixed SQL. The pandas-only `get_meta` path
  and federated queries are outside this source's scope.

## Partitioning and limits

Partition only read-only queries that are safe to repeat. Use a simple,
non-null integer column for `partition_on`. ConnectorX wraps the original
SELECT in a derived table for the range and partitions. It rejects
data-modifying CTEs but cannot detect side effects in functions. Bounds
must fit a signed 64-bit integer. Use explicit queries when SQL cannot be
wrapped safely or the driver rejects derived tables. Multiple queries must
return compatible columns in the same order. Rows can arrive out of order.
`pre_execution_query` runs on each connection, including the range lookup.

Pass ConnectorX options as URL query parameters or in `database_options`.
Other connection attributes go to the driver. Use `server_key` when a driver
expects a different name for `Server`.

| Option | Behaviour |
| --- | --- |
| `max_connections` | Limits this read to the requested number of connections, up to eight. Defaults to the partition count capped at eight. |
| `login_timeout_secs`, `query_timeout_secs` | Request positive whole-second timeouts from the driver. Drivers can exceed or ignore them. |
| `lob_strategy` | `bounded` uses columnar buffers. Use `piecewise` to read long or unknown-width columns with `SQLGetData` when supported. |
| `replace_invalid_utf8`, `replace_invalid_utf16` | Default to false. Set to true to replace invalid sequences with U+FFFD. |

`ODBC_BATCH_SIZE` defaults to 1,024 rows for tables. Streaming uses
`batch_size`. The maximum is 65,536 rows. `ODBC_MAX_STR_LEN` defaults to
1,024 for unknown widths. ConnectorX reduces rowsets to fit 64 MiB of bound
buffers per active partition. Piecewise reads also reject oversized rows,
truncation and ambiguous lengths. Arrow output, driver allocations and the
stream queue need additional memory. A table collects the entire result.
Closing and dropping a stream stops further fetches once an in-flight driver
call returns.

## Types

| ODBC metadata | Arrow | pandas |
| --- | --- | --- |
| Integer types | Int64 | int64 or nullable Int64 |
| REAL, FLOAT, DOUBLE | Float32 or Float64 | float32 or float64 |
| NUMERIC, DECIMAL | Decimal128 with declared precision and scale | `decimal.Decimal` |
| BIT | Boolean | bool or object |
| Character and wide character types | Utf8 | string or object |
| Binary types | LargeBinary | bytes |
| DATE, TIME, TIMESTAMP | Date32, Time64 or Timestamp with microsecond time precision | datetime, time or timestamp |

Decimal precision must be 1–38 and scale must be between zero and precision.
Inexact rescaling and sub-microsecond temporal precision are rejected.
Unknown types fail by default. Cast them in SQL or explicitly set
`ODBC_TYPE_FALLBACK_TO_VARCHAR=true` to request a driver text conversion.

## Test with PostgreSQL

With Docker and the PostgreSQL Unicode ODBC driver installed, run these
commands from the repository root. Set `POSTGRES_ODBC_DRIVER` to the
registered name or full driver path if it differs. The second command uses
the ODBC-enabled Python environment built above.

```sh
python3 scripts/odbc_postgres.py cargo test --locked -p connectorx \
  --no-default-features --features "src_odbc dst_arrow fptr" \
  --lib --test test_odbc -- --nocapture --test-threads=1
python3 scripts/odbc_postgres.py connectorx-python/.venv/bin/python -m pytest \
  connectorx-python/connectorx/tests/test_{connection_url,odbc}.py
```

The helper starts a loopback-only PostgreSQL 16 container, seeds synthetic
rows, runs the command and stops the container. Other drivers can report
different metadata or support different timeout and long-value behaviour.
