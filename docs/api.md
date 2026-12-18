# Basic usage
ConnectorX enables you to run SQL queries and load data from databases into Python in the fastest and most memory efficient way.

## API
```python
connectorx.read_sql(
    conn: Union[str, ConnectionUrl, Dict[str, Union[str, ConnectionUrl]]],
    query: Union[List[str], str],
    *,
    return_type: str = "pandas",
    protocol: Optional[str] = None,
    partition_on: Optional[str] = None,
    partition_range: Optional[Tuple[int, int]] = None,
    partition_num: Optional[int] = None,
    index_col: Optional[str] = None,
    strategy: Optional[str] = None,
    pre_execution_query: Optional[Union[str, List[str]]] = None,
    **kwargs,
)
```

## Parameters
- `conn: Union[str, ConnectionUrl, Dict[str, Union[str, ConnectionUrl]]]`: Connection string URI, `ConnectionUrl`, raw ODBC connection string, or dict of database names (key) and connection strings or `ConnectionUrl` objects (value) for querying multiple databases.
  - Please check out [here](https://sfu-db.github.io/connector-x/databases.html) for connection string examples of each database
- `query: Union[str, List[str]]`: SQL query or list of partitioned SQL queries for fetching data.
- `return_type: str = "pandas"`: The return type of this function. It can be `arrow`, `arrow_stream`, `pandas`, `modin`, `dask` or `polars`.
- `protocol: Optional[str]`: The protocol used to fetch data from source. When omitted, ConnectorX chooses the default protocol for the backend. Check out [here](./databases.md) to see more details.
- `partition_on: Optional[str]`: The column to partition the result.
- `partition_range: Optional[Tuple[int, int]]`: The value range of the partition column.
- `partition_num: Optional[int]`: The number of partitions to generate.
- `index_col: Optional[str]`: The index column to set for the result dataframe. Only applicable when `return_type` is `pandas`, `modin` or `dask`. 
- `strategy: Optional[str]`: Strategy of rewriting the federated query for join pushdown.
- `pre_execution_query: Optional[Union[str, List[str]]]`: SQL query or list of SQL queries executed before the main query. Can be used to set runtime configurations using `SET` statements. Supported for PostgreSQL and MySQL dispatcher routes, and for generic ODBC, Sybase, and Db2 when using the Arrow-backed Python paths.
- `**kwargs`: Additional backend options. For `return_type="arrow_stream"`, pass `batch_size: int` to set the maximum number of rows in each streamed batch. When omitted, `batch_size` defaults to `10000`.

Generic ODBC, Sybase, and IBM Db2 use the Rust Arrow route. The default `return_type="pandas"` path reads a complete Arrow table first and then converts it to pandas in Python with `table.to_pandas` and nullable pandas integer types for each integer width containing NULLs, so both pandas and pyarrow must be installed for that path. Use `return_type="arrow"` when you want the `pyarrow.Table` directly, `return_type="polars"` for a Polars DataFrame, or `return_type="modin"`/`return_type="dask"` when you want ConnectorX to wrap the pandas result. Use `return_type="arrow_stream"` explicitly when you want a `pyarrow.RecordBatchReader`; ConnectorX does not implicitly convert an open stream to pandas.

On M1 staging an empty ODBC table retains its column types and names. Decimal128 uses the reported precision and scale. Only zero digits may be discarded during rescaling. The legacy row parser can reject exact values outside its smaller decimal range. See the [staging limits](fork/m1.md) before selecting a batch size. After partial consumption close the reader and release all references. Cancellation takes effect between driver calls. Configure login and query timeouts for your driver.

The lower-level row-wise pandas extension path is not supported for generic ODBC, Sybase, or IBM Db2. Use the public `connectorx.read_sql` wrapper so these sources stay on the direct Arrow path.

For native PostgreSQL and MySQL reads, setup runs once on each physical
connection used by the source, including before metadata discovery.
Reusing the connection for counting or fetching keeps that setup. Different
connections have independent sessions. Avoid side effects on shared tables.

For generic ODBC, Sybase, and Db2 Arrow-backed routes, `pre_execution_query` is executed on every ODBC connection ConnectorX opens for the read: once before metadata discovery and once before each partition query fetch. Automatic partition-range discovery also runs the pre-execution queries on its connection. Use explicit bounds to avoid this query.

## `ConnectionUrl`

`ConnectionUrl` helps build URL-style connection strings without hand-encoding every component. It supports SQLite, BigQuery, server-style backends, and generic ODBC.

Generic ODBC requires exactly one of `driver` or `dsn`:

```python
from connectorx import ConnectionUrl

conn = ConnectionUrl(
    backend="odbc",
    driver="PostgreSQL Unicode",
    username="connectorx",
    password="connectorx",
    server="127.0.0.1",
    port=5432,
    database="connectorx",
)
```

DSN-only ODBC connections can omit the server fields. If credentials are supplied without a server, ConnectorX encodes them as `UID` and `PWD` ODBC options:

```python
from connectorx import ConnectionUrl

conn = ConnectionUrl(
    backend="odbc",
    dsn="Warehouse DSN",
    username="connectorx",
    password="connectorx",
)
```

Raw ODBC connection strings are also accepted directly when you need exact driver-specific keywords:

```python
import connectorx as cx

conn = "Driver={SQLite3};Database=/tmp/example.db;"
df = cx.read_sql(conn, "select * from example")
table = cx.read_sql(conn, "select * from example", return_type="arrow")
```

## Errors
- Errors raised while reading the data, such as a failed connection, an invalid query or a value that cannot be converted, are raised as `RuntimeError` for every `return_type`. Invalid arguments are raised as `ValueError` before any query is sent.
- With `return_type="arrow_stream"`, an error that happens after the stream has started is raised when the next batch is taken from the reader, not by `read_sql`. Batches received before the error stay valid, and the reader ends after the error.

  ```python
  import connectorx as cx

  reader = cx.read_sql(mysql_url, "SELECT * FROM events", return_type="arrow_stream")
  try:
      for batch in reader:
          process(batch)
  except RuntimeError as e:
      ...  # the batches processed so far are complete
  ```

- A value that the database accepts but the result type cannot represent raises an error instead of being converted silently. For example, MySQL accepts the zero date `'0000-00-00'`, which has no Arrow or pandas equivalent. Convert such values in SQL, e.g. `NULLIF(col, '0000-00-00')` or `CAST(col AS CHAR)`.
- A `pyo3_runtime.PanicException` is a bug in ConnectorX. Please report it on [GitHub](https://github.com/sfu-db/connector-x/issues) with the query and the column types.

## Examples
- Read a DataFrame from a SQL using a single thread

  ```python
  import connectorx as cx

  postgres_url = "postgresql://username:password@server:port/database"
  query = "SELECT * FROM lineitem"

  cx.read_sql(postgres_url, query)
  ```

- Read a DataFrame parallelly using 10 threads by automatically partitioning the provided SQL on the partition column (`partition_range` will be automatically  queried if not given)

  ```python
  import connectorx as cx

  postgres_url = "postgresql://username:password@server:port/database"
  query = "SELECT * FROM lineitem"

  cx.read_sql(postgres_url, query, partition_on="l_orderkey", partition_num=10)
  ```

- Read a DataFrame parallelly using 2 threads by manually providing two partition SQLs (the schemas of all the query results should be same)

  ```python
  import connectorx as cx

  postgres_url = "postgresql://username:password@server:port/database"
  queries = ["SELECT * FROM lineitem WHERE l_orderkey <= 30000000", "SELECT * FROM lineitem WHERE l_orderkey > 30000000"]

  cx.read_sql(postgres_url, queries)

  ```
  
- Read a DataFrame parallelly using 4 threads from a more complex query

  ```python
  import connectorx as cx

  postgres_url = "postgresql://username:password@server:port/database"
  query = f"""
  SELECT l_orderkey,
         SUM(l_extendedprice * ( 1 - l_discount )) AS revenue,
         o_orderdate,
         o_shippriority
  FROM   customer,
         orders,
         lineitem
  WHERE  c_mktsegment = 'BUILDING'
         AND c_custkey = o_custkey
         AND l_orderkey = o_orderkey
         AND o_orderdate < DATE '1995-03-15'
         AND l_shipdate > DATE '1995-03-15'
  GROUP  BY l_orderkey,
            o_orderdate,
            o_shippriority 
  """

  cx.read_sql(postgres_url, query, partition_on="l_orderkey", partition_num=4)

  ```

- Read a DataFrame from a SQL joined from multiple databases (experimental, only support PostgreSQL for now)

  ```python
  import connectorx as cx

  db1 = "postgresql://username1:password1@server1:port1/database1"
  db2 = "postgresql://username2:password2@server2:port2/database2"
  query = "SELECT * FROM db1.nation n, db2.region r where n.n_regionkey = r.r_regionkey"

  cx.read_sql({"db1": db1, "db2": db2}, query)

  ```

### Native query pagination

For native PostgreSQL reads, partitioning a paginated query applies
the partition bounds to the selected page. Use a deterministic ordering
with a unique tie-breaker to select the same rows in every partition.
The combined output has no guaranteed order. A count over a compound
query such as `UNION ALL` covers the entire result including duplicates.

PostgreSQL range and text search results keep their original labels,
including duplicate names, when converted to text. Access duplicate
Arrow fields by position or set unique aliases in the input query for
consumers that require distinct names.
