from __future__ import annotations

import logging

import pytest
from metricflow_semantics.errors.error_classes import InvalidQueryException

from metricflow.dataflow.nodes.combine_bound_output import CombineBoundOutputNode
from metricflow.dataflow.nodes.compute_metrics import ComputeMetricsNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from tests_metricflow.fixtures.bound_query_fixtures import bound_query, nodes
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("passthrough", [False, True])
def test_top_level_sales_and_derived_input_have_distinct_paths(
    bound_fixture: MetricFlowEngineTestFixture, passthrough: bool
) -> None:
    """The same metric in separate requested roots keeps each root's grain."""
    query = bound_query(bound_fixture, (("sales", "buyer__country"), ("adjusted_sales", "seller__country")))
    plan = bound_fixture.dataflow_plan_builder.build_plan(
        query, optimizations=frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION} if passthrough else ())
    )
    sales_nodes = [
        node
        for node in nodes(plan.sink_node)
        if type(node) is ComputeMetricsNode and any(spec.element_name == "sales" for spec in node.computed_metric_specs)
    ]
    assert len(sales_nodes) == 2
    assert {tuple(spec.dunder_name for spec in node._aggregated_to_elements) for node in sales_nodes} == {
        ("buyer__country",),
        ("seller__country",),
    }


@pytest.mark.parametrize("passthrough", [False, True])
@pytest.mark.parametrize("metric", ["adjusted_sales", "sales_ratio"])
def test_derived_and_ratio_inherit_root_group_by(
    bound_fixture: MetricFlowEngineTestFixture, passthrough: bool, metric: str
) -> None:
    """Every recursive input inherits the requested metric's source path."""
    query = bound_query(bound_fixture, ((metric, "seller__country"),))
    plan = bound_fixture.dataflow_plan_builder.build_plan(
        query, optimizations=frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION} if passthrough else ())
    )
    computations = [node for node in nodes(plan.sink_node) if type(node) is ComputeMetricsNode]
    assert computations
    assert all(
        {spec.dunder_name for spec in node._aggregated_to_elements} == {"seller__country"} for node in computations
    )


@pytest.mark.parametrize("passthrough", [False, True])
def test_dfs_and_passthrough_preserve_bound_roots(
    bound_fixture: MetricFlowEngineTestFixture, passthrough: bool
) -> None:
    """Both strategies finish requested roots before the public-key boundary."""
    query = bound_query(bound_fixture, (("sales", "buyer__country"), ("sales_ratio", "seller__country")))
    plan = bound_fixture.dataflow_plan_builder.build_plan(
        query, optimizations=frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION} if passthrough else ())
    )
    bound_node = plan.sink_node.parent_nodes[0]
    assert type(bound_node) is CombineBoundOutputNode
    assert [binding.metric_specs[0].element_name for binding in bound_node.parent_bindings] == ["sales", "sales_ratio"]
    with pytest.raises(InvalidQueryException):
        bound_query(bound_fixture, (("sales", "missing__country"),))
