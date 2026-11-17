from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Sequence

from metricflow_semantics.dag.id_prefix import IdPrefix, StaticIdPrefix
from metricflow_semantics.dag.mf_dag import DisplayedProperty
from metricflow_semantics.instances import BoundOutputKeyInstance, InstanceSet, MetricInstance
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.bound_query_spec import BoundKeySource
from metricflow_semantics.specs.column_assoc import ColumnAssociationResolver
from metricflow_semantics.specs.metric_spec import MetricSpec
from metricflow_semantics.toolkit.visitor import VisitorOutputT
from typing_extensions import override

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.dataflow_plan_visitor import DataflowPlanNodeVisitor

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BoundParentBinding:
    """Describe the public keys and requested metrics contributed by one parent."""

    # A source spec may feed multiple distinct output keys.
    key_sources: tuple[BoundKeySource, ...]
    # Exact metric specs that this parent contributes to the final output.
    metric_specs: tuple[MetricSpec, ...]


@dataclass(frozen=True, eq=False)
class CombineBoundOutputNode(DataflowPlanNode):
    """Align already grouped metric branches using their public output keys."""

    # Public output slots in request order.
    output_keys: tuple[BoundOutputKeySpec, ...]
    # Index i describes the parent node in slot i.
    parent_bindings: tuple[BoundParentBinding, ...]

    def __post_init__(self) -> None:  # noqa: D105
        super().__post_init__()
        if not self.parent_nodes or len(self.parent_nodes) != len(self.parent_bindings):
            raise ValueError("CombineBoundOutputNode requires a binding for every parent and at least one parent")

        if len({key.element_name for key in self.output_keys}) != len(self.output_keys):
            raise ValueError("Bound output key names must be unique")

        output_keys = set(self.output_keys)
        metric_specs: set[MetricSpec] = set()
        for parent_index, binding in enumerate(self.parent_bindings):
            if (
                len(binding.key_sources) != len(output_keys)
                or {key_source.output_key for key_source in binding.key_sources} != output_keys
            ):
                raise ValueError(f"Parent {parent_index} must bind every output key exactly once")
            if not binding.metric_specs:
                raise ValueError(f"Parent {parent_index} must contribute at least one requested metric")
            for metric_spec in binding.metric_specs:
                if metric_spec in metric_specs:
                    raise ValueError(f"Requested metric has more than one source: {metric_spec}")
                metric_specs.add(metric_spec)

    @staticmethod
    def create(
        parent_nodes: Sequence[DataflowPlanNode],
        output_keys: tuple[BoundOutputKeySpec, ...],
        parent_bindings: tuple[BoundParentBinding, ...],
    ) -> CombineBoundOutputNode:
        """Create a combine node with bindings in parent slot order."""
        return CombineBoundOutputNode(
            parent_nodes=tuple(parent_nodes), output_keys=output_keys, parent_bindings=parent_bindings
        )

    @classmethod
    @override
    def id_prefix(cls) -> IdPrefix:
        return StaticIdPrefix.DATAFLOW_NODE_COMBINE_BOUND_OUTPUT_ID_PREFIX

    @override
    def accept(self, visitor: DataflowPlanNodeVisitor[VisitorOutputT]) -> VisitorOutputT:
        return visitor.visit_combine_bound_output_node(self)

    @property
    @override
    def description(self) -> str:
        return "Combine Bound Output"

    @property
    @override
    def displayed_properties(self) -> Sequence[DisplayedProperty]:
        return (
            *super().displayed_properties,
            DisplayedProperty("output_keys", self.output_keys),
            DisplayedProperty("parent_bindings", self.parent_bindings),
        )

    @override
    def functionally_identical(self, other_node: DataflowPlanNode) -> bool:
        return (
            type(other_node) is CombineBoundOutputNode
            and self.output_keys == other_node.output_keys
            and self.parent_bindings == other_node.parent_bindings
        )

    @override
    def with_new_parents(self, new_parent_nodes: Sequence[DataflowPlanNode]) -> CombineBoundOutputNode:
        """Replace parents in their original slots while keeping each slot's binding."""
        return self.create(new_parent_nodes, self.output_keys, self.parent_bindings)

    def reorder_parents(self, permutation: tuple[int, ...]) -> CombineBoundOutputNode:
        """Reorder parent nodes and bindings together using the original slot indices."""
        if sorted(permutation) != list(range(len(self.parent_nodes))):
            raise ValueError("Expected a permutation of the parent indices")
        return self.create(
            tuple(self.parent_nodes[index] for index in permutation),
            self.output_keys,
            tuple(self.parent_bindings[index] for index in permutation),
        )

    def resolve_output_instance_set(
        self,
        parent_instance_sets: Sequence[InstanceSet],
        column_association_resolver: ColumnAssociationResolver,
    ) -> InstanceSet:
        """Validate the inferred parent outputs and project only public keys and requested metrics."""
        if len(parent_instance_sets) != len(self.parent_bindings):
            raise ValueError("Expected one instance set per parent slot")

        metric_instances: list[MetricInstance] = []
        for parent_index, (binding, instance_set) in enumerate(zip(self.parent_bindings, parent_instance_sets)):
            source_specs = tuple(instance.spec for instance in instance_set.linkable_instances)
            for key_source in binding.key_sources:
                if source_specs.count(key_source.source_spec) != 1:
                    raise ValueError(
                        f"Parent {parent_index} must provide exactly one instance of {key_source.source_spec} "
                        f"for output key {key_source.output_key.element_name!r}"
                    )

            for metric_spec in binding.metric_specs:
                matching_metrics = tuple(
                    instance for instance in instance_set.metric_instances if instance.spec == metric_spec
                )
                if len(matching_metrics) != 1:
                    raise ValueError(f"Parent {parent_index} must provide exactly one instance of {metric_spec}")
                metric_instances.append(matching_metrics[0].with_new_spec(metric_spec, column_association_resolver))

        return InstanceSet(
            bound_output_key_instances=tuple(
                BoundOutputKeyInstance(spec=key, associated_columns=(column_association_resolver.resolve_spec(key),))
                for key in self.output_keys
            ),
            metric_instances=tuple(metric_instances),
        )
