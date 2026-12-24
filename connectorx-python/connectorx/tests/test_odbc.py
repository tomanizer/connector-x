"""Opt-in tests for an ODBC build and the disposable PostgreSQL fixture."""

import datetime as dt
import gc
import os
from decimal import Decimal

import pytest

import connectorx as cx

pytestmark = pytest.mark.skipif(
    os.environ.get("CONNECTORX_ODBC_TESTCONTAINER") != "1",
    reason="requires the seeded ODBC PostgreSQL fixture",
)


def url() -> str:
    return os.environ["ODBC_URL"]


def read_stream(kind, query):
    import pyarrow as pa

    stream = cx.read_sql(
        url() + "&max_connections=1", query, return_type=kind, batch_size=1
    )
    if kind == "arrow_c_stream":
        return pa.RecordBatchReader.from_stream(stream)
    return stream


EDGE = """
    select id, amount, created_at, event_time, payload, wide_text, nullable_text
    from cx_odbc_edge order by id
"""


def test_arrow_pandas_polars():
    import pandas as pd
    import pyarrow as pa

    conn = url() + "&lob_strategy=piecewise"
    table = cx.read_sql(conn, EDGE, return_type="arrow")
    assert table.schema.field("amount").type == pa.decimal128(18, 4)
    assert table.schema.field("payload").type == pa.large_binary()
    assert table.schema.field("wide_text").type == pa.string()
    expected = {
        "id": [1, 2],
        "amount": [Decimal("123.4567"), Decimal("-9.0001")],
        "created_at": [
            dt.datetime(2024, 1, 1, 12, 34, 56, 123456),
            dt.datetime(2024, 1, 2, 0, 0, 0, 1),
        ],
        "event_time": [dt.time(13, 14, 15, 123456), dt.time(0, 0, 1, 1)],
        "payload": [b"\x00\x01\x02\xff", b"hello"],
        "wide_text": ["Grüße 東京", "plain"],
        "nullable_text": [None, "present"],
    }
    assert table.to_pydict() == expected
    assert (
        cx.read_sql(conn, EDGE, return_type="polars").to_dict(as_series=False)
        == expected
    )

    frame = cx.read_sql(conn, EDGE, index_col="id")
    assert frame.index.name == "id"
    assert frame.index.tolist() == expected["id"]
    for name in frame:
        if name == "nullable_text":
            assert pd.isna(frame.loc[1, name])
            assert frame.loc[2, name] == "present"
        else:
            assert frame[name].tolist() == expected[name]


def test_pandas_nullable_integer_and_decimal():
    import pandas as pd

    query = """
        select case when id = 1 then cast(9007199254740993 as bigint) end as big_id,
               cast(99999999999999999999999999999999999999 as decimal(38,0)) as amount
        from cx_odbc_test order by id
    """
    frame = cx.read_sql(os.environ["ODBC_CONN"], query)
    assert str(frame.big_id.dtype) == "Int64"
    assert int(frame.big_id.iloc[0]) == 2**53 + 1
    assert pd.isna(frame.big_id.iloc[1])
    assert frame.amount.tolist() == [Decimal("9" * 38)] * 2


def test_empty_results_have_column_types():
    import pyarrow as pa

    query = "select amount from cx_odbc_edge where 1 = 0"
    table = cx.read_sql(url(), query, return_type="arrow")
    assert table.num_rows == 0
    assert table.schema.field("amount").type == pa.decimal128(18, 4)
    assert list(cx.read_sql(url(), query)) == ["amount"]


def test_pre_execution_applies_to_bounds_and_both_partitions():
    frame = cx.read_sql_pandas(
        "select id from cx_odbc_local",
        url(),
        partition_on="id",
        partition_num=2,
        pre_execution_queries=[
            "create temp table cx_odbc_local (id int)",
            "insert into cx_odbc_local values (1), (2), (3), (4)",
        ],
    )
    assert sorted(frame.id) == [1, 2, 3, 4]


@pytest.mark.parametrize("kind", ["arrow_stream", "arrow_c_stream"])
def test_stream_batches_schema_and_early_drop(kind):
    import pyarrow as pa

    reader = read_stream(kind, "select amount from cx_odbc_edge order by id")
    assert reader.schema.field("amount").type == pa.decimal128(18, 4)
    assert [b.column(0).to_pylist() for b in reader] == [
        [Decimal("123.4567")],
        [Decimal("-9.0001")],
    ]
    reader = read_stream(kind, "select generate_series(1, 10000) as id")
    assert reader.read_next_batch().num_rows == 1
    reader.close()
    del reader
    gc.collect()
    assert read_stream(kind, "select 1 as id").read_all().to_pydict() == {"id": [1]}


@pytest.mark.parametrize("kind", ["arrow_stream", "arrow_c_stream"])
def test_stream_propagates_producer_failure(kind):
    with pytest.raises((RuntimeError, OSError, ValueError), match="worker failed"):
        read_stream(
            kind, ["select 1 as id", "select id from missing_fixture"]
        ).read_all()
