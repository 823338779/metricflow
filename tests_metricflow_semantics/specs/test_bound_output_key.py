from __future__ import annotations

import logging
import pickle
from dataclasses import replace

import pytest
from metricflow_semantics.filters.time_constraint import TimeRangeConstraint
from metricflow_semantics.instances import BoundOutputKeyInstance, InstanceSet, group_instances_by_type
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.bound_query_spec import BoundKeySource, BoundMetricSpec, BoundQuerySpec
from metricflow_semantics.specs.column_assoc import ColumnAssociation
from metricflow_semantics.specs.dimension_spec import DimensionSpec
from metricflow_semantics.specs.dunder_column_association_resolver import DunderColumnAssociationResolver
from metricflow_semantics.specs.entity_spec import EntitySpec
from metricflow_semantics.specs.instance_spec import LinkableInstanceSpec
from metricflow_semantics.specs.metric_spec import MetricSpec
from metricflow_semantics.specs.order_by_spec import OrderBySpec
from metricflow_semantics.specs.query_spec import InputSpecOrder, MetricFlowQuerySpec
from metricflow_semantics.specs.spec_set import InstanceSpecSet
from metricflow_semantics.specs.spec_set_transforms import ToElementNameSet
from metricflow_semantics.specs.time_dimension_spec import TimeDimensionSpec
from metricflow_semantics.test_helpers.example_project_configuration import (
    EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE,
)
from metricflow_semantics.time.granularity import ExpandedTimeGranularity

from metricflow.plan_conversion.instance_set_transforms.instance_converters import (
    ChangeAssociatedColumns,
    SelectElementsTransform,
)
from metricflow.plan_conversion.instance_set_transforms.select_columns import CreateSelectColumnsForInstances
from metricflow.plan_conversion.to_sql_plan.output_column_orderer import (
    InputOrderPreservingOrderer,
    LegacyTypeGroupedOrderer,
    TypeGroupedOrderer,
)
from metricflow_semantic_interfaces.dataclass_serialization import DataClassDeserializer, DataclassSerializer
from metricflow_semantic_interfaces.parsing.objects import YamlConfigFile
from metricflow_semantic_interfaces.references import EntityReference
from metricflow_semantic_interfaces.test_utils import as_datetime
from metricflow_semantic_interfaces.type_enums import TimeGranularity
from tests_metricflow_semantics.query.conftest import BOOKINGS_YAML, query_parser_from_yaml

logger = logging.getLogger(__name__)


def test_bound_key_is_not_source_dimension() -> None:
    """Public identity has no source path and resolves to its exact output name."""
    country_key = BoundOutputKeySpec(element_name="country", position=0, kind="categorical", grain=None)
    buyer_country_spec = DimensionSpec(element_name="country", entity_links=(EntityReference("buyer"),))
    assert country_key != buyer_country_spec
    assert not issubclass(BoundOutputKeySpec, LinkableInstanceSpec)
    assert country_key.dunder_name == "country"
    assert DunderColumnAssociationResolver().resolve_spec(country_key).column_name == "country"
    specs = InstanceSpecSet.create_from_specs((country_key, buyer_country_spec))
    assert specs.bound_output_key_specs == (country_key,)
    assert specs.linkable_specs == [buyer_country_spec]
    assert specs.transform(ToElementNameSet()) == {"country"}


def test_duplicate_source_keeps_two_output_slots() -> None:
    """Dedupe uses public slot identity even when both slots share one source."""
    output_keys = tuple(
        BoundOutputKeySpec(element_name=name, position=index, kind="categorical", grain=None)
        for index, name in enumerate(("country", "country_copy"))
    )
    source = DimensionSpec(element_name="country", entity_links=(EntityReference("buyer"),))
    mappings = tuple(BoundKeySource(output_key=key, source_spec=source) for key in output_keys)
    assert [key.element_name for key in output_keys] == ["country", "country_copy"]
    assert mappings[0].source_spec == mappings[1].source_spec
    specs = InstanceSpecSet.create_from_specs(output_keys)
    assert specs.merge(specs).dedupe().bound_output_key_specs == output_keys
    instances = tuple(
        BoundOutputKeyInstance(spec=key, associated_columns=(ColumnAssociation(key.element_name),))
        for key in output_keys
    )
    instance_set = group_instances_by_type(instances)
    assert instance_set.dimension_instances == ()
    assert instance_set.linkable_instances == ()
    assert InstanceSet.merge([instance_set, instance_set]).bound_output_key_instances == instances
    assert instance_set.without_simple_metric_inputs() == instance_set


def test_bound_spec_survives_copy_and_serialization() -> None:
    """The whole parsed query retains each source and public output identity."""
    key = BoundOutputKeySpec(element_name="country", position=0, kind="categorical", grain=None)
    source = DimensionSpec(element_name="country", entity_links=(EntityReference("buyer"),))
    metric = MetricSpec.create(element_name="sales")
    source_query = MetricFlowQuerySpec(metric_specs=(metric,), dimension_specs=(source,))
    bound = BoundQuerySpec(
        output_keys=(key,),
        metric_bindings=(
            BoundMetricSpec(
                metric_spec=metric, key_sources=(BoundKeySource(key, source),), source_query_spec=source_query
            ),
        ),
    )
    original = MetricFlowQuerySpec(
        metric_specs=(metric,),
        bound_query_spec=bound,
        input_spec_order=InputSpecOrder(group_by_item_specs=(key,), metric_specs=(metric,)),
        order_by_specs=(OrderBySpec(instance_spec=key, descending=True),),
        limit=3,
    )
    restored = pickle.loads(pickle.dumps(original))
    updated_time = original.with_time_range_constraint(
        TimeRangeConstraint(start_time=as_datetime("2020-01-01"), end_time=as_datetime("2020-02-01"))
    )
    assert restored.bound_query_spec == original.bound_query_spec
    assert restored == original
    assert updated_time.bound_query_spec is not None
    assert updated_time.bound_query_spec.output_keys == bound.output_keys
    updated_binding = updated_time.bound_query_spec.metric_bindings[0]
    assert updated_binding.metric_spec == metric
    assert updated_binding.key_sources == bound.metric_bindings[0].key_sources
    assert updated_binding.source_query_spec == source_query.with_time_range_constraint(
        updated_time.time_range_constraint
    )
    assert replace(original, limit=4).bound_query_spec == bound
    assert original.linkable_specs.as_tuple == ()
    serialized = DataclassSerializer().pydantic_serialize(key)
    assert DataClassDeserializer().pydantic_deserialize(BoundOutputKeySpec, serialized) == key


@pytest.mark.parametrize("kind", ["categorical", "time", "entity"])
def test_bound_key_selection_and_output_order(kind: str) -> None:
    """Selector and all output orderers preserve independent public columns."""
    keys = tuple(
        BoundOutputKeySpec(element_name=name, position=index, kind=kind, grain="month" if kind == "time" else None)
        for index, name in enumerate(("country", "country_copy"))
    )
    instance_set = InstanceSet(
        bound_output_key_instances=tuple(
            BoundOutputKeyInstance(spec=key, associated_columns=(ColumnAssociation("source_country"),))
            for key in reversed(keys)
        )
    )
    resolver = DunderColumnAssociationResolver()
    changed = instance_set.transform(ChangeAssociatedColumns(resolver))
    assert tuple(instance.associated_column.column_name for instance in changed.bound_output_key_instances) == (
        "country_copy",
        "country",
    )
    selected = instance_set.transform(
        SelectElementsTransform(include_specs=InstanceSpecSet(bound_output_key_specs=(keys[1],)))
    )
    assert selected.spec_set.bound_output_key_specs == (keys[1],)
    excluded = instance_set.transform(
        SelectElementsTransform(exclude_specs=InstanceSpecSet(bound_output_key_specs=(keys[1],)))
    )
    assert excluded.spec_set.bound_output_key_specs == (keys[0],)
    result = instance_set.transform(CreateSelectColumnsForInstances(table_alias="branch", column_resolver=resolver))
    assert {column.column_alias for column in result.get_columns()} == {"country", "country_copy"}
    order = InputSpecOrder(group_by_item_specs=keys, metric_specs=())
    for orderer in (InputOrderPreservingOrderer(order), TypeGroupedOrderer(order), LegacyTypeGroupedOrderer()):
        assert [column.column_alias for column in result.get_columns(orderer)] == ["country", "country_copy"]


@pytest.mark.parametrize("kind", ["metric", "unknown"])
def test_invalid_bound_key_kind(kind: str) -> None:
    """Only categorical, time, and entity public keys are supported."""
    with pytest.raises(ValueError, match="kind"):
        BoundOutputKeySpec(element_name="country", position=0, kind=kind, grain=None)


@pytest.mark.parametrize(
    "source_query",
    [
        MetricFlowQuerySpec(limit=2),
        MetricFlowQuerySpec(order_by_specs=(OrderBySpec(MetricSpec.create(element_name="sales"), False),)),
    ],
)
def test_bound_source_rejects_final_order_and_limit(source_query: MetricFlowQuerySpec) -> None:
    """Branches must be complete before alignment and final sorting/limiting."""
    with pytest.raises(ValueError, match="source_query_spec"):
        BoundMetricSpec(
            metric_spec=MetricSpec.create(element_name="sales"), key_sources=(), source_query_spec=source_query
        )


def test_bound_output_names_must_be_unique() -> None:
    """Different slots cannot share the same physical output column name."""
    keys = tuple(
        BoundOutputKeySpec(element_name="country", position=index, kind="categorical", grain=None) for index in range(2)
    )
    with pytest.raises(ValueError, match="output.*name"):
        BoundQuerySpec(output_keys=keys, metric_bindings=())


def test_bound_instance_serialization() -> None:
    """Concrete public keys and their column associations support native JSON serialization."""
    key = BoundOutputKeySpec(element_name="country", position=0, kind="categorical", grain=None)
    instance = BoundOutputKeyInstance(spec=key, associated_columns=(ColumnAssociation("branch_country"),))
    serialized = DataclassSerializer().pydantic_serialize(instance)
    assert DataClassDeserializer().pydantic_deserialize(BoundOutputKeyInstance, serialized) == instance
    instance_set = InstanceSet(bound_output_key_instances=(instance,))
    serialized_set = DataclassSerializer().pydantic_serialize(instance_set)
    assert DataClassDeserializer().pydantic_deserialize(InstanceSet, serialized_set) == instance_set


def test_bound_query_round_trip_preserves_source_types_and_filter_lookup() -> None:
    """Trusted internal persistence retains real source specs and query filter resolution."""
    parser = query_parser_from_yaml(
        [EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE, YamlConfigFile(filepath="inline", contents=BOOKINGS_YAML)]
    )
    source_query = parser.parse_and_validate_query(
        metric_names=["bookings"],
        group_by_names=["booking__is_instant"],
        where_constraint_strs=["{{ Dimension('booking__is_instant') }} = '1'"],
    ).query_spec
    sources = (
        source_query.dimension_specs[0],
        TimeDimensionSpec(
            element_name="metric_time",
            entity_links=(),
            time_granularity=ExpandedTimeGranularity.from_time_granularity(TimeGranularity.MONTH),
        ),
        EntitySpec(element_name="booking", entity_links=()),
    )
    keys = tuple(
        BoundOutputKeySpec(element_name=name, position=index, kind=kind, grain=grain)
        for index, (name, kind, grain) in enumerate(
            (("instant", "categorical", None), ("month", "time", "month"), ("booking", "entity", None))
        )
    )
    bound = BoundQuerySpec(
        output_keys=keys,
        metric_bindings=(
            BoundMetricSpec(
                metric_spec=source_query.metric_specs[0],
                key_sources=tuple(BoundKeySource(key, source) for key, source in zip(keys, sources)),
                source_query_spec=source_query,
            ),
        ),
    )
    original = MetricFlowQuerySpec(bound_query_spec=bound)
    restored = pickle.loads(pickle.dumps(original))
    restored_binding = restored.bound_query_spec.metric_bindings[0]
    assert tuple(type(mapping.source_spec) for mapping in restored_binding.key_sources) == (
        DimensionSpec,
        TimeDimensionSpec,
        EntitySpec,
    )
    original_lookup = source_query.filter_spec_resolution_lookup
    restored_lookup = restored_binding.source_query_spec.filter_spec_resolution_lookup
    assert original_lookup.spec_resolutions
    for resolution in original_lookup.spec_resolutions:
        assert restored_lookup.checked_resolved_spec(resolution.lookup_key) == original_lookup.checked_resolved_spec(
            resolution.lookup_key
        )
    assert restored_binding.source_query_spec.filter_intersection == source_query.filter_intersection


def test_bound_source_rejects_nested_binding() -> None:
    """A source query is always an ordinary native query."""
    source_query = MetricFlowQuerySpec(bound_query_spec=BoundQuerySpec(output_keys=(), metric_bindings=()))
    with pytest.raises(ValueError, match="source_query_spec"):
        BoundMetricSpec(
            metric_spec=MetricSpec.create(element_name="sales"), key_sources=(), source_query_spec=source_query
        )
