from __future__ import annotations

import logging
from dataclasses import replace

import pytest
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByParameter, MetricGroupByBinding
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet

from metricflow.data_table.mf_table import MetricFlowDataTable
from metricflow.dataflow.nodes.combine_bound_output import CombineBoundOutputNode
from metricflow.dataflow.nodes.order_by_limit import OrderByLimitNode
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from tests_metricflow.engine import test_value_mapping_query
from tests_metricflow.fixtures.bound_query_fixtures import nodes
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture

logger = logging.getLogger(__name__)
mapping_engine = test_value_mapping_query.mapping_engine


def _request() -> MetricFlowQueryRequest:
    return MetricFlowQueryRequest.create(
        metric_names=["requests_count"],
        bound_group_by=(
            BoundGroupByParameter(
                "status", (MetricGroupByBinding("requests_count", DimensionOrEntityParameter("request__status")),)
            ),
            DimensionOrEntityParameter("request__channel"),
        ),
        order_by_names=["status"],
        limit=2,
    )


def test_query_and_explain_share_one_plan(mapping_engine: MetricFlowEngine, monkeypatch: pytest.MonkeyPatch) -> None:
    """Explain is read-free, while query fetches the rendered plan once on the same client."""
    calls: list[str] = []
    original = mapping_engine._sql_client.query

    def query(stmt: str, sql_bind_parameter_set: SqlBindParameterSet = SqlBindParameterSet()) -> MetricFlowDataTable:
        calls.append(stmt)
        return original(stmt, sql_bind_parameter_set)

    monkeypatch.setattr(mapping_engine._sql_client, "query", query)
    explanation = mapping_engine.explain(_request())
    assert calls == []
    result = mapping_engine.query(_request())
    assert calls == [explanation.sql_statement.sql]
    assert result.sql == explanation.sql_statement.sql
    assert result.result_df is not None
    assert len(result.result_df.rows) == 2


def test_binding_disables_only_output_mapping(mapping_engine: MetricFlowEngine) -> None:
    """Bound and shared keys remain raw; later ordinary queries still display labels."""
    request = replace(_request(), limit=None)
    result = mapping_engine.query(request)
    assert result.result_df is not None
    assert set(result.result_df.rows) == {
        (200, 1, 100),
        (404, 1, 20),
        (502, 2, 10),
        (503, 2, 4),
        (504, 2, 5),
        (None, 2, 6),
    }
    explanation = mapping_engine.explain(request)
    assert explanation.query_spec.output_value_mapping_specs == ()
    assert "status_codes" not in explanation.sql_statement.sql
    ordinary = mapping_engine.query(
        MetricFlowQueryRequest.create(
            metric_names=["requests_count"],
            group_by_names=["request__status"],
            order_by_names=["-requests_count"],
            limit=3,
        )
    )
    assert ordinary.result_df is not None
    assert ordinary.result_df.rows == (("成功", 100), ("失败", 20), ("失败", 10))


def test_final_limit_is_not_applied_to_branches(bound_fixture: MetricFlowEngineTestFixture) -> None:
    """Only the final alignment is limited, preserving contributions from all branches."""
    engine = bound_fixture.metricflow_engine
    client = engine._sql_client
    client.execute("CREATE SCHEMA IF NOT EXISTS test")
    client.execute(
        "CREATE OR REPLACE TABLE test.orders AS SELECT * FROM (VALUES (1,2,10,DATE '2020-01-01'), (2,3,20,DATE '2020-01-01'), (3,1,30,DATE '2020-01-01')) t(buyer_id,seller_id,amount,ds)"
    )
    for entity in ("buyer", "seller"):
        client.execute(
            f"CREATE OR REPLACE TABLE test.{entity} AS SELECT * FROM (VALUES (1,'A'),(2,'B'),(3,'C')) t(id,country)"
        )
    request = MetricFlowQueryRequest.create(
        metric_names=["sales", "adjusted_sales"],
        bound_group_by=(
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales", DimensionOrEntityParameter("buyer__country")),
                    MetricGroupByBinding("adjusted_sales", DimensionOrEntityParameter("seller__country")),
                ),
            ),
        ),
        order_by_names=["country"],
        limit=2,
    )
    explanation = engine.explain(request)
    combined = next(node for node in nodes(explanation.dataflow_plan.sink_node) if type(node) is CombineBoundOutputNode)
    assert not any(type(node) is OrderByLimitNode for parent in combined.parent_nodes for node in nodes(parent))
    result = engine.query(request)
    assert result.result_df is not None
    assert result.result_df.rows == (("A", 10, 60), ("B", 20, 20))
