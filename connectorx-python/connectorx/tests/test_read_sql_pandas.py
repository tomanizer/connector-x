import pytest

import connectorx as cx


@pytest.mark.parametrize("queries", ["SET a = 1", ["SET a = 1", "SET b = 2"]])
def test_read_sql_pandas_runs_pre_execution_queries(monkeypatch, queries) -> None:
    seen = []

    def fake_read_sql(*args, **kwargs):
        seen.append(kwargs["pre_execution_queries"])
        raise InterruptedError

    monkeypatch.setattr(cx, "_read_sql", fake_read_sql)
    with pytest.raises(InterruptedError):
        cx.read_sql_pandas(
            "SELECT 1", "postgresql://u:p@localhost:1/db", pre_execution_queries=queries
        )
    assert seen == [[queries] if isinstance(queries, str) else queries]
