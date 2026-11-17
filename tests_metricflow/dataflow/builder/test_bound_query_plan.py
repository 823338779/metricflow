from __future__ import annotations

import logging
from dataclasses import replace

import pytest
from metricflow_semantics.filters.time_constraint import TimeRangeConstraint
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByParameter, MetricGroupByBinding
from metricflow_semantics.specs.order_by_spec import OrderBySpec
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter, MetricParameter

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.nodes.combine_bound_output import CombineBoundOutputNode
from metricflow.dataflow.nodes.constrain_time import ConstrainTimeRangeNode
from metricflow.dataflow.nodes.order_by_limit import OrderByLimitNode
from metricflow.dataflow.nodes.read_sql_source import ReadSqlSourceNode
from metricflow.dataflow.nodes.where_filter import WhereFilterNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow_semantic_interfaces.test_utils import as_datetime
from tests_metricflow.fixtures.bound_query_fixtures import bound_query, nodes
from tests_metricflow.fixtures.manifest_fixtures import MetricFlowEngineTestFixture

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("passthrough", [False, True])
def test_compatible_same_source_metrics_still_share_scan(
    bound_fixture: MetricFlowEngineTestFixture, passthrough: bool
) -> None:
    """Binding mode preserves the native optimizer's compatible scan reduction."""
    optimizations = {DataflowPlanOptimization.SOURCE_SCAN}
    if passthrough:
        optimizations.add(DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION)
    original = bound_fixture.query_parser.parse_and_validate_query(
        metric_names=("sales", "sales_count"), group_by_names=("buyer__country",)
    ).query_spec
    bound = bound_query(bound_fixture, (("sales", "buyer__country"), ("sales_count", "buyer__country")))
    old_plan = bound_fixture.dataflow_plan_builder.build_plan(original, optimizations=frozenset(optimizations))
    new_plan = bound_fixture.dataflow_plan_builder.build_plan(bound, optimizations=frozenset(optimizations))

    # Count occurrences, including repeat reads referenced from independent branches.
    def scan_count(node: DataflowPlanNode) -> int:
        return int(type(node) is ReadSqlSourceNode) + sum(scan_count(parent) for parent in node.parent_nodes)

    assert scan_count(new_plan.sink_node) == scan_count(old_plan.sink_node)
    assert type(new_plan.sink_node.parent_nodes[0]) is CombineBoundOutputNode
    assert len(new_plan.sink_node.parent_nodes[0].parent_nodes) == 1


def test_different_paths_do_not_create_cross_product_grouping(bound_fixture: MetricFlowEngineTestFixture) -> None:
    """Optimized siblings keep their source-key mappings in their own parent slots."""
    query = bound_query(bound_fixture, (("sales", "buyer__country"), ("sales_count", "seller__country")))
    plan = bound_fixture.dataflow_plan_builder.build_plan(
        query, optimizations=DataflowPlanOptimization.all_optimizations()
    )
    combined = plan.sink_node.parent_nodes[0]
    assert type(combined) is CombineBoundOutputNode
    assert len(combined.parent_nodes) == 2
    resolver = bound_fixture._node_output_resolver
    for parent, binding in zip(combined.parent_nodes, combined.parent_bindings):
        output = resolver.get_output_data_set(parent).instance_set
        assert tuple(output.spec_set.linkable_specs) == tuple(key.source_spec for key in binding.key_sources)
        assert output.spec_set.metric_specs == binding.metric_specs
    assert [binding.key_sources[0].source_spec.dunder_name for binding in combined.parent_bindings] == [
        "buyer__country",
        "seller__country",
    ]


@pytest.mark.parametrize("copy_mode", ["original", "override", "clear"])
def test_copy_before_build_preserves_branch_time_ranges(
    bound_fixture: MetricFlowEngineTestFixture, copy_mode: str
) -> None:
    """Parsed native ranges survive building, while explicit copies update every root."""
    initial = bound_fixture.query_parser.parse_and_validate_query(
        metric_names=("sales", "sales_count"),
        bound_group_by=(
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales", DimensionOrEntityParameter("buyer__country")),
                    MetricGroupByBinding("sales_count", DimensionOrEntityParameter("seller__country")),
                ),
            ),
        ),
        time_constraint_start=as_datetime("2020-01-01"),
        time_constraint_end=as_datetime("2020-02-01"),
    ).query_spec
    assert initial.time_range_constraint is None
    assert initial.bound_query_spec is not None
    initial_range = initial.bound_query_spec.metric_bindings[0].source_query_spec.time_range_constraint
    assert initial_range is not None
    replacement = TimeRangeConstraint(as_datetime("2021-01-01"), as_datetime("2021-02-01"))
    query = (
        initial
        if copy_mode == "original"
        else initial.with_time_range_constraint(replacement if copy_mode == "override" else None)
    )
    expected = initial_range if copy_mode == "original" else replacement if copy_mode == "override" else None
    assert query.bound_query_spec is not None
    for binding in query.bound_query_spec.metric_bindings:
        assert binding.source_query_spec.time_range_constraint == expected
    plan = bound_fixture.dataflow_plan_builder.build_plan(query)
    boundary = plan.sink_node.parent_nodes[0]
    assert type(boundary) is CombineBoundOutputNode
    for parent in boundary.parent_nodes:
        ranges = [node.time_range_constraint for node in nodes(parent) if type(node) is ConstrainTimeRangeNode]
        assert (expected in ranges) if expected else not ranges
    assert all(
        binding.source_query_spec.time_range_constraint == initial_range
        for binding in initial.bound_query_spec.metric_bindings
    )


def test_bound_sink_orders_and_limits_only_after_alignment(bound_fixture: MetricFlowEngineTestFixture) -> None:
    """The final sink uses public key identities and the caller's exact limit."""
    query = bound_query(bound_fixture, (("sales", "buyer__country"), ("sales_count", "seller__country")))
    assert query.bound_query_spec is not None
    query = replace(query, order_by_specs=(OrderBySpec(query.bound_query_spec.output_keys[0], False),), limit=7)
    plan = bound_fixture.dataflow_plan_builder.build_plan(query)
    ordered = plan.sink_node.parent_nodes[0]
    assert type(ordered) is OrderByLimitNode
    assert ordered.limit == 7
    assert ordered.order_by_specs == query.order_by_specs
    assert type(ordered.parent_nodes[0]) is CombineBoundOutputNode
    assert all(type(node) is not OrderByLimitNode for node in nodes(ordered.parent_nodes[0]))


def test_shared_filter_is_applied_to_each_native_root(bound_fixture: MetricFlowEngineTestFixture) -> None:
    """Root filter lookup retains the shared query's globally resolved filter."""
    query = bound_fixture.query_parser.parse_and_validate_query(
        metric_names=("sales", "adjusted_sales"),
        bound_group_by=(
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales", DimensionOrEntityParameter("buyer__country")),
                    MetricGroupByBinding("adjusted_sales", DimensionOrEntityParameter("seller__country")),
                ),
            ),
        ),
        where_constraint_strs=["{{ Dimension('buyer__country') }} = 'US'"],
    ).query_spec
    boundary = bound_fixture.dataflow_plan_builder.build_plan(query).sink_node.parent_nodes[0]
    assert type(boundary) is CombineBoundOutputNode
    for parent in boundary.parent_nodes:
        filters = [spec for node in nodes(parent) if type(node) is WhereFilterNode for spec in node.filter_specs]
        assert any(spec.where_sql == "buyer__country = 'US'" for spec in filters)


def test_bound_parent_mappings_use_unaliased_computed_specs(bound_fixture: MetricFlowEngineTestFixture) -> None:
    """Source aliases name public keys, while parent mappings identify real computed outputs."""
    query = bound_fixture.query_parser.parse_and_validate_query(
        metrics=(MetricParameter("sales", alias="total_sales"),),
        bound_group_by=(
            BoundGroupByParameter(
                "country", (MetricGroupByBinding("sales", DimensionOrEntityParameter("buyer__country")),)
            ),
            DimensionOrEntityParameter("seller__country", alias="seller_country"),
        ),
    ).query_spec
    plan = bound_fixture.dataflow_plan_builder.build_plan(query)
    boundary = next(node for node in nodes(plan.sink_node) if type(node) is CombineBoundOutputNode)
    output = boundary.resolve_output_instance_set(
        [
            bound_fixture._node_output_resolver.get_output_data_set(parent).instance_set
            for parent in boundary.parent_nodes
        ],
        bound_fixture.column_association_resolver,
    )
    assert [key.element_name for key in output.spec_set.bound_output_key_specs] == ["country", "seller_country"]
    assert output.spec_set.metric_specs[0].alias is None
