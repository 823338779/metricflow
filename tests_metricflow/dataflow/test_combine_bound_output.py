from __future__ import annotations

import logging

import pytest
from metricflow_semantics.instances import BoundOutputKeyInstance, InstanceSet
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.query_parser import MetricFlowQueryParser
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.bound_query_spec import BoundKeySource
from metricflow_semantics.specs.column_assoc import ColumnAssociation, ColumnAssociationResolver
from metricflow_semantics.specs.dimension_spec import DimensionSpec
from metricflow_semantics.specs.metric_spec import MetricSpec

from metricflow.dataflow.builder.dataflow_plan_builder import DataflowPlanBuilder
from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.nodes.combine_bound_output import BoundParentBinding, CombineBoundOutputNode
from metricflow.dataflow.optimizer.source_scan.source_scan_optimizer import SourceScanOptimizer
from metricflow.plan_conversion.to_sql_plan.dataflow_to_subquery import DataflowNodeToSqlSubqueryVisitor
from metricflow_semantic_interfaces.references import EntityReference

logger = logging.getLogger(__name__)

_COUNTRY = BoundOutputKeySpec(element_name="country", position=0, kind="categorical", grain=None)
_COUNTRY_COPY = BoundOutputKeySpec(element_name="country_copy", position=1, kind="categorical", grain=None)
_LISTING_COUNTRY = DimensionSpec(element_name="country_latest", entity_links=(EntityReference("listing"),))
_BOOKING_INSTANT = DimensionSpec(element_name="is_instant", entity_links=(EntityReference("booking"),))
_BOOKINGS = MetricSpec.create(element_name="bookings")
_BOOKING_VALUE = MetricSpec.create(element_name="booking_value")
_VIEWS = MetricSpec.create(element_name="views")


@pytest.fixture
def output_resolver(
    column_association_resolver: ColumnAssociationResolver,
    simple_semantic_manifest_lookup: SemanticManifestLookup,
) -> DataflowNodeToSqlSubqueryVisitor:
    """Resolve instances from real native parent plans."""
    return DataflowNodeToSqlSubqueryVisitor(
        column_association_resolver=column_association_resolver,
        semantic_manifest_lookup=simple_semantic_manifest_lookup,
    )


@pytest.fixture
def booking_branch(query_parser: MetricFlowQueryParser, dataflow_plan_builder: DataflowPlanBuilder) -> DataflowPlanNode:
    """Build a branch grouped by its booking dimension."""
    query_spec = query_parser.parse_and_validate_query(
        metric_names=("bookings",),
        group_by_names=("booking__is_instant",),
    ).query_spec
    return dataflow_plan_builder.build_plan(query_spec).sink_node.parent_nodes[0]


@pytest.fixture
def view_branch(query_parser: MetricFlowQueryParser, dataflow_plan_builder: DataflowPlanBuilder) -> DataflowPlanNode:
    """Build a branch grouped by its listing dimension."""
    query_spec = query_parser.parse_and_validate_query(
        metric_names=("views",),
        group_by_names=("listing__country_latest",),
    ).query_spec
    return dataflow_plan_builder.build_plan(query_spec).sink_node.parent_nodes[0]


def _resolve_output(
    node: CombineBoundOutputNode,
    output_resolver: DataflowNodeToSqlSubqueryVisitor,
    column_association_resolver: ColumnAssociationResolver,
) -> InstanceSet:
    return node.resolve_output_instance_set(
        parent_instance_sets=tuple(
            output_resolver.get_output_data_set(parent_node).instance_set for parent_node in node.parent_nodes
        ),
        column_association_resolver=column_association_resolver,
    )


def test_node_preserves_mapping_when_parents_reordered(
    booking_branch: DataflowPlanNode,
    view_branch: DataflowPlanNode,
    output_resolver: DataflowNodeToSqlSubqueryVisitor,
    column_association_resolver: ColumnAssociationResolver,
) -> None:
    """Permute real branches with their source paths, then restore their original mapping."""
    booking_binding = BoundParentBinding((BoundKeySource(_COUNTRY, _BOOKING_INSTANT),), (_BOOKINGS,))
    view_binding = BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_VIEWS,))
    node = CombineBoundOutputNode.create((booking_branch, view_branch), (_COUNTRY,), (booking_binding, view_binding))

    reordered = node.reorder_parents((1, 0))
    assert reordered.parent_nodes == (view_branch, booking_branch)
    assert reordered.parent_bindings == (view_binding, booking_binding)
    assert _resolve_output(reordered, output_resolver, column_association_resolver).spec_set.metric_specs == (
        _VIEWS,
        _BOOKINGS,
    )

    restored = reordered.reorder_parents((1, 0))
    assert restored.parent_nodes == node.parent_nodes
    assert restored.functionally_identical(node)
    assert _resolve_output(restored, output_resolver, column_association_resolver).spec_set.metric_specs == (
        _BOOKINGS,
        _VIEWS,
    )
    with pytest.raises(ValueError, match="permutation"):
        node.reorder_parents((1, 1))


def test_with_new_parents_replaces_slots(booking_branch: DataflowPlanNode, view_branch: DataflowPlanNode) -> None:
    """A rewrite with the same slots retains their original bindings."""
    booking_binding = BoundParentBinding((BoundKeySource(_COUNTRY, _BOOKING_INSTANT),), (_BOOKINGS,))
    view_binding = BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_VIEWS,))
    node = CombineBoundOutputNode.create((booking_branch, view_branch), (_COUNTRY,), (booking_binding, view_binding))
    replacement = booking_branch.with_new_parents(booking_branch.parent_nodes)
    rewritten = node.with_new_parents((replacement, view_branch))
    assert rewritten.parent_nodes == (replacement, view_branch)
    assert rewritten.parent_bindings == (booking_binding, view_binding)
    with pytest.raises(ValueError, match="parent"):
        node.with_new_parents((replacement,))


def test_single_parent_is_projection(
    view_branch: DataflowPlanNode,
    output_resolver: DataflowNodeToSqlSubqueryVisitor,
    column_association_resolver: ColumnAssociationResolver,
) -> None:
    """Preserve both public slots even when they use the same source column."""
    node = CombineBoundOutputNode.create(
        (view_branch,),
        (_COUNTRY, _COUNTRY_COPY),
        (
            BoundParentBinding(
                (BoundKeySource(_COUNTRY, _LISTING_COUNTRY), BoundKeySource(_COUNTRY_COPY, _LISTING_COUNTRY)),
                (_VIEWS,),
            ),
        ),
    )
    output = _resolve_output(node, output_resolver, column_association_resolver)
    assert output.spec_set.bound_output_key_specs == (_COUNTRY, _COUNTRY_COPY)
    assert output.spec_set.metric_specs == (_VIEWS,)
    assert output.linkable_instances == ()
    assert [instance.associated_columns[0].column_name for instance in output.bound_output_key_instances] == [
        "country",
        "country_copy",
    ]


def test_different_bindings_are_not_equivalent(booking_branch: DataflowPlanNode) -> None:
    """Different source paths with the same parents and requested outputs change the operation."""
    original = (BoundParentBinding((BoundKeySource(_COUNTRY, _BOOKING_INSTANT),), (_BOOKINGS,)),)
    changed = (BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_BOOKINGS,)),)
    node = CombineBoundOutputNode.create((booking_branch,), (_COUNTRY,), original)
    other_node = CombineBoundOutputNode.create((booking_branch,), (_COUNTRY,), changed)
    assert not node.functionally_identical(other_node)
    assert len({node: original, other_node: changed}) == 2
    assert "is_instant" in node.structure_text()


def test_rejects_incomplete_key_bindings(view_branch: DataflowPlanNode) -> None:
    """Require one source binding for every public key in each parent slot."""
    with pytest.raises(ValueError, match="output key"):
        CombineBoundOutputNode.create(
            (view_branch,),
            (_COUNTRY, _COUNTRY_COPY),
            (BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_VIEWS,)),),
        )


def test_rejects_duplicate_metric_sources(view_branch: DataflowPlanNode) -> None:
    """A requested metric can be assigned to only one parent."""
    binding = BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_VIEWS,))
    with pytest.raises(ValueError, match="metric"):
        CombineBoundOutputNode.create((view_branch, view_branch), (_COUNTRY,), (binding, binding))


@pytest.mark.parametrize(
    "binding",
    (
        BoundParentBinding((BoundKeySource(_COUNTRY, _BOOKING_INSTANT),), (_VIEWS,)),
        BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_BOOKINGS,)),
    ),
    ids=("missing-source-key", "missing-requested-metric"),
)
def test_requires_bound_specs_in_parent_output(
    view_branch: DataflowPlanNode,
    output_resolver: DataflowNodeToSqlSubqueryVisitor,
    column_association_resolver: ColumnAssociationResolver,
    binding: BoundParentBinding,
) -> None:
    """Reject an assigned source or metric that the parent does not output."""
    node = CombineBoundOutputNode.create((view_branch,), (_COUNTRY,), (binding,))
    with pytest.raises(ValueError, match="Parent"):
        _resolve_output(node, output_resolver, column_association_resolver)


def test_output_instances_exclude_internal_inputs(
    query_parser: MetricFlowQueryParser,
    dataflow_plan_builder: DataflowPlanBuilder,
    output_resolver: DataflowNodeToSqlSubqueryVisitor,
    column_association_resolver: ColumnAssociationResolver,
) -> None:
    """Keep only the public keys and requested metrics through parent optimization."""
    query_spec = query_parser.parse_and_validate_query(
        metric_names=("bookings", "booking_value"),
        group_by_names=("listing__country_latest",),
    ).query_spec
    parent = dataflow_plan_builder.build_plan(query_spec).sink_node.parent_nodes[0]
    assert output_resolver.get_output_data_set(parent).instance_set.spec_set.metric_specs == (
        _BOOKINGS,
        _BOOKING_VALUE,
    )
    node = CombineBoundOutputNode.create(
        (parent,),
        (_COUNTRY,),
        (BoundParentBinding((BoundKeySource(_COUNTRY, _LISTING_COUNTRY),), (_BOOKINGS,)),),
    )

    optimized_node = SourceScanOptimizer().optimize(node.as_plan()).sink_node
    assert type(optimized_node) is CombineBoundOutputNode
    assert optimized_node.parent_nodes[0] is not parent
    assert optimized_node.functionally_identical(node)
    output = _resolve_output(optimized_node, output_resolver, column_association_resolver)
    assert output == InstanceSet(
        metric_instances=(output_resolver.get_output_data_set(parent).instance_set.metric_instances[0],),
        bound_output_key_instances=(
            BoundOutputKeyInstance(spec=_COUNTRY, associated_columns=(ColumnAssociation("country"),)),
        ),
    )
