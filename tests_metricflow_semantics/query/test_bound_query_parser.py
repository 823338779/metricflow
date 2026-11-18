from __future__ import annotations

import logging
import textwrap
from dataclasses import dataclass

import pytest
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.naming.naming_scheme import QueryItemLocation
from metricflow_semantics.naming.object_builder_scheme import ObjectBuilderNamingScheme
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_location import WhereFilterLocationType
from metricflow_semantics.query.query_parser import MetricFlowQueryParser
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import ResolverInputForGroupByItem
from metricflow_semantics.specs.bound_group_by_parameter import (
    BoundGroupByInput,
    BoundGroupByParameter,
    MetricGroupByBinding,
)
from metricflow_semantics.specs.patterns.typed_patterns import GroupByMetricPattern
from metricflow_semantics.specs.query_param_implementations import (
    DimensionOrEntityParameter,
    MetricParameter,
    OrderByParameter,
    TimeDimensionParameter,
)
from metricflow_semantics.specs.spec_set import group_spec_by_type
from metricflow_semantics.test_helpers.example_project_configuration import (
    EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE,
)

from metricflow_semantic_interfaces.parsing.objects import YamlConfigFile
from metricflow_semantic_interfaces.parsing.where_filter.jinja_object_parser import JinjaObjectParser
from tests_metricflow_semantics.query.conftest import BOOKINGS_YAML, query_parser_from_yaml
from tests_metricflow_semantics.query.test_query_parser import REVENUE_YAML

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GroupByMetricParameter:
    """Use the native parameter protocol for a group-by-metric expression."""

    name: str = "Metric('sales_amount', ['market'])"
    alias: str | None = None

    def query_resolver_input(self, semantic_manifest_lookup: SemanticManifestLookup) -> ResolverInputForGroupByItem:
        """Produce the native object-builder pattern."""
        scheme = ObjectBuilderNamingScheme()
        call = JinjaObjectParser.parse_call_parameter_sets(
            "{{ " + self.name + " }}", custom_granularity_names=(), query_item_location=QueryItemLocation.NON_ORDER_BY
        ).metric_call_parameter_sets[0]
        return ResolverInputForGroupByItem(
            input_obj=self,
            input_obj_naming_scheme=scheme,
            spec_pattern=GroupByMetricPattern.from_call_parameter_set(call),
            alias=self.alias,
        )


@pytest.fixture(scope="module")
def bound_parser() -> MetricFlowQueryParser:
    """Two independent metric roots with one common joined dimension."""
    models = []
    for metric_name, entity in (("sales_amount", "buyer"), ("refund_amount", "seller")):
        models.append(
            textwrap.dedent(
                f"""\
        semantic_model:
          name: {entity}_source
          node_relation: {{schema_name: test, alias: {entity}}}
          defaults: {{agg_time_dimension: ds}}
          primary_entity: {entity}
          entities:
            - {{name: market, type: foreign, expr: market_id}}
          measures:
            - {{name: {metric_name}_measure, agg: sum, expr: amount}}
          dimensions:
            - {{name: country, type: categorical}}
            - name: ds
              type: time
              type_params: {{time_granularity: day}}
        ---
        metric:
          name: {metric_name}
          description: Test metric
          type: simple
          type_params: {{measure: {metric_name}_measure}}
          filter: "{{{{ Dimension('{entity}__country') }}}} != 'excluded'"
        """
            )
        )
    models.append(
        textwrap.dedent(
            """\
    semantic_model:
      name: market_source
      node_relation: {schema_name: test, alias: market}
      entities:
        - {name: market, type: primary, expr: market_id}
      dimensions:
        - {name: region, type: categorical}
    ---
    metric:
      name: adjusted_sales
      description: Derived test
      type: derived
      type_params:
        expr: sales_amount
        metrics:
          - name: sales_amount
            filter: "{{ Dimension('buyer__country') }} != 'input_excluded'"
    ---
    metric:
      name: cumulative_sales
      description: Cumulative test
      type: cumulative
      type_params:
        measure: sales_amount_measure
        cumulative_type_params: {window: 7 days}
    ---
    metric:
      name: offset_sales
      description: Offset test
      type: derived
      type_params:
        expr: prior_sales
        metrics:
          - {name: sales_amount, alias: prior_sales, offset_window: 1 month}
    """
        )
    )
    return query_parser_from_yaml(
        [EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE]
        + [YamlConfigFile(filepath=f"bound_{index}", contents=model) for index, model in enumerate(models)]
    )


def country_binding(name: str = "country") -> BoundGroupByParameter:
    """Create the independent country paths."""
    return BoundGroupByParameter(
        name,
        (
            MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("buyer__country")),
            MetricGroupByBinding("refund_amount", DimensionOrEntityParameter("seller__country")),
        ),
    )


def test_binding_resolves_each_metric_path(bound_parser: MetricFlowQueryParser) -> None:
    """Resolve each source in its own metric context and retain final-only ordering."""
    parsed = bound_parser.parse_and_validate_query(
        metric_names=["SALES_AMOUNT", "refund_amount", "sales_amount"],
        bound_group_by=(country_binding(),),
        order_by_names=["country", "-sales_amount"],
        limit=17,
    )
    bound = parsed.query_spec.bound_query_spec
    assert bound is not None
    assert [item.metric_spec.element_name for item in bound.metric_bindings] == ["sales_amount", "refund_amount"]
    assert bound.metric_bindings[0].key_sources[0].source_spec.dunder_name == "buyer__country"
    assert bound.metric_bindings[1].key_sources[0].source_spec.dunder_name == "seller__country"
    assert parsed.query_spec.order_by_specs[0].instance_spec == bound.output_keys[0]
    assert parsed.query_spec.limit == 17
    assert not parsed.query_spec.linkable_specs.as_tuple
    for binding in bound.metric_bindings:
        assert binding.source_query_spec.bound_query_spec is None
        assert binding.source_query_spec.limit is None
        assert not binding.source_query_spec.order_by_specs


@pytest.mark.parametrize(
    "inputs",
    [
        (),
        (DimensionOrEntityParameter("market__region"),),
        (
            BoundGroupByParameter(
                "country", (MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("buyer__country")),)
            ),
        ),
        (BoundGroupByParameter("country", country_binding().bindings + (country_binding().bindings[0],)),),
        (
            BoundGroupByParameter(
                "country",
                country_binding().bindings
                + (MetricGroupByBinding("unknown", DimensionOrEntityParameter("buyer__country")),),
            ),
        ),
        (country_binding("Bad-name"),),
        (country_binding("sales_amount"),),
        (country_binding(), country_binding()),
        (
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("buyer__missing")),
                    country_binding().bindings[1],
                ),
            ),
        ),
        (
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("buyer__country", alias="alias")),
                    country_binding().bindings[1],
                ),
            ),
        ),
        (
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("market")),
                    MetricGroupByBinding("refund_amount", DimensionOrEntityParameter("market")),
                ),
            ),
        ),
        (
            BoundGroupByParameter(
                "period",
                (
                    MetricGroupByBinding("sales_amount", TimeDimensionParameter("metric_time")),
                    MetricGroupByBinding("refund_amount", TimeDimensionParameter("metric_time")),
                ),
            ),
        ),
        (
            BoundGroupByParameter(
                "period",
                (
                    MetricGroupByBinding("sales_amount", TimeDimensionParameter("metric_time", "day")),
                    MetricGroupByBinding("refund_amount", TimeDimensionParameter("metric_time", "month")),
                ),
            ),
        ),
        (
            BoundGroupByParameter(
                "country",
                (
                    MetricGroupByBinding("sales_amount", TimeDimensionParameter("metric_time", "day")),
                    country_binding().bindings[1],
                ),
            ),
        ),
        (country_binding(), TimeDimensionParameter("metric_time")),
        (country_binding("market__region"), DimensionOrEntityParameter("market__region")),
    ],
)
def test_invalid_bound_inputs(bound_parser: MetricFlowQueryParser, inputs: tuple[BoundGroupByInput, ...]) -> None:
    """Reject invalid bindings with native query errors."""
    with pytest.raises(InvalidQueryException):
        bound_parser.parse_and_validate_query(metric_names=["sales_amount", "refund_amount"], bound_group_by=inputs)


def test_reject_legacy_group_by_and_unknown_order(bound_parser: MetricFlowQueryParser) -> None:
    """The two grouping interfaces are exclusive and sorting names must be outputs."""
    with pytest.raises(InvalidQueryException, match="group_by"):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(),),
            group_by_names=["market__region"],
        )
    with pytest.raises(InvalidQueryException, match="group_by"):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(),),
            group_by=(DimensionOrEntityParameter("market__region"),),
        )
    with pytest.raises(InvalidQueryException, match="order"):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(),),
            order_by_names=["buyer__country"],
        )


@pytest.mark.parametrize("min_max_only,apply_group_by", [(True, True), (False, False)])
def test_unsupported_parser_modes(
    bound_parser: MetricFlowQueryParser, min_max_only: bool, apply_group_by: bool
) -> None:
    """Reject unsupported query modes before ordinary parsing."""
    with pytest.raises(InvalidQueryException, match="bound_group_by"):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(),),
            min_max_only=min_max_only,
            apply_group_by=apply_group_by,
        )


def test_shared_filter_is_validated_for_all_metrics_then_resolved_per_root(bound_parser: MetricFlowQueryParser) -> None:
    """Retain query, definition, and input filter locations in each native root lookup."""
    inputs = (
        BoundGroupByParameter(
            "country",
            (
                MetricGroupByBinding("adjusted_sales", DimensionOrEntityParameter("buyer__country")),
                MetricGroupByBinding("refund_amount", DimensionOrEntityParameter("seller__country")),
            ),
        ),
    )
    parsed = bound_parser.parse_and_validate_query(
        metric_names=["adjusted_sales", "refund_amount"],
        bound_group_by=inputs,
        where_constraint_strs=["{{ Dimension('market__region') }} = 'west'"],
    )
    bound = parsed.query_spec.bound_query_spec
    assert bound is not None
    for binding in bound.metric_bindings:
        lookup = binding.source_query_spec.filter_spec_resolution_lookup
        query_locations = [
            item.lookup_key.filter_location
            for item in lookup.spec_resolutions
            if item.lookup_key.filter_location.location_type == WhereFilterLocationType.QUERY
        ]
        assert query_locations
        assert all(location.metric_references == (binding.metric_spec.reference,) for location in query_locations)
        kinds = {item.lookup_key.filter_location.location_type for item in lookup.spec_resolutions}
        assert WhereFilterLocationType.METRIC in kinds
        if binding.metric_spec.element_name == "adjusted_sales":
            assert WhereFilterLocationType.INPUT_METRIC in kinds
    with pytest.raises(InvalidQueryException):
        bound_parser.parse_and_validate_query(
            metric_names=["adjusted_sales", "refund_amount"],
            bound_group_by=inputs,
            where_constraint_strs=["{{ Dimension('buyer__country') }} = 'US'"],
        )


def test_public_alias_is_not_a_source_where_path(bound_parser: MetricFlowQueryParser) -> None:
    """Public aliases are never substituted into source WHERE expressions."""
    with pytest.raises(InvalidQueryException):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(),),
            where_constraint_strs=["{{ Dimension('country') }} = 'US'"],
        )


def test_mixed_order_and_duplicate_source_slots(bound_parser: MetricFlowQueryParser) -> None:
    """Preserve public slot order while deduplicating native source aggregation keys."""
    parsed = bound_parser.parse_and_validate_query(
        metric_names=["sales_amount", "refund_amount"],
        bound_group_by=(
            country_binding(),
            DimensionOrEntityParameter("market"),
            country_binding("country_again"),
            TimeDimensionParameter("metric_time", "month"),
        ),
        order_by=(
            OrderByParameter(TimeDimensionParameter("metric_time", "month")),
            OrderByParameter(DimensionOrEntityParameter("country")),
            OrderByParameter(MetricParameter("sales_amount"), descending=True),
        ),
    )
    bound = parsed.query_spec.bound_query_spec
    assert bound is not None
    assert [key.element_name for key in bound.output_keys] == [
        "country",
        "market",
        "country_again",
        "metric_time__month",
    ]
    assert parsed.query_spec.input_spec_order.group_by_item_specs == bound.output_keys
    assert parsed.query_spec.order_by_specs[0].instance_spec == bound.output_keys[3]
    for binding in bound.metric_bindings:
        assert binding.key_sources[0].source_spec == binding.key_sources[2].source_spec
        assert len(binding.key_sources) == 4
        assert len(binding.source_query_spec.linkable_specs.as_tuple) == 3


@pytest.mark.parametrize("metric_name", ["cumulative_sales", "offset_sales"])
def test_required_metric_time_can_be_bound(bound_parser: MetricFlowQueryParser, metric_name: str) -> None:
    """Validate time requirements against each complete root, not the shared-only scope."""
    parsed = bound_parser.parse_and_validate_query(
        metric_names=[metric_name],
        bound_group_by=(
            BoundGroupByParameter(
                "period", (MetricGroupByBinding(metric_name, TimeDimensionParameter("metric_time", "month")),)
            ),
        ),
    )
    assert parsed.query_spec.bound_query_spec is not None
    with pytest.raises(InvalidQueryException):
        bound_parser.parse_and_validate_query(
            metric_names=[metric_name],
            bound_group_by=(
                BoundGroupByParameter(
                    "country", (MetricGroupByBinding(metric_name, DimensionOrEntityParameter("buyer__country")),)
                ),
            ),
        )


def test_shared_filter_keeps_global_time_grain() -> None:
    """A shared filter's implicit grain cannot change when lowered to each root."""
    parser = query_parser_from_yaml(
        [
            EXAMPLE_PROJECT_CONFIGURATION_YAML_CONFIG_FILE,
            YamlConfigFile(filepath="bookings", contents=BOOKINGS_YAML),
            YamlConfigFile(filepath="revenue", contents=REVENUE_YAML),
        ]
    )
    parsed = parser.parse_and_validate_query(
        metric_names=["bookings", "revenue"],
        bound_group_by=(
            BoundGroupByParameter(
                "category",
                (
                    MetricGroupByBinding("bookings", DimensionOrEntityParameter("booking__is_instant")),
                    MetricGroupByBinding("revenue", DimensionOrEntityParameter("revenue_instance__country")),
                ),
            ),
        ),
        where_constraint_strs=["{{ TimeDimension('metric_time') }} >= '2020-01-15'"],
    )
    bound = parsed.query_spec.bound_query_spec
    assert bound is not None
    for binding in bound.metric_bindings:
        resolutions = binding.source_query_spec.filter_spec_resolution_lookup.spec_resolutions
        query_resolutions = [
            item
            for item in resolutions
            if item.lookup_key.filter_location.location_type == WhereFilterLocationType.QUERY
        ]
        assert query_resolutions
        for resolution in query_resolutions:
            assert resolution.resolved_spec is not None
            assert (
                group_spec_by_type(resolution.resolved_spec.spec).time_dimension_specs[0].time_granularity_name
                == "month"
            )
            assert resolution.lookup_key.filter_location.metric_references == (binding.metric_spec.reference,)


@pytest.mark.parametrize(
    "order",
    [
        OrderByParameter(MetricParameter("country")),
        OrderByParameter(DimensionOrEntityParameter("sales_amount")),
        OrderByParameter(TimeDimensionParameter("country", "month")),
        OrderByParameter(DimensionOrEntityParameter("market__region", alias="missing_alias")),
    ],
)
def test_structured_order_preserves_native_field_semantics(
    bound_parser: MetricFlowQueryParser, order: OrderByParameter
) -> None:
    """A named public key must not erase the structured input's native type or alias."""
    with pytest.raises(InvalidQueryException, match="order"):
        bound_parser.parse_and_validate_query(
            metric_names=["sales_amount", "refund_amount"],
            bound_group_by=(country_binding(), DimensionOrEntityParameter("market__region")),
            order_by=(order,),
        )


def test_group_by_metric_is_not_supported(bound_parser: MetricFlowQueryParser) -> None:
    """Reject group-by-metric explicitly whether shared or bound."""
    input_cases: tuple[tuple[BoundGroupByInput, ...], ...] = (
        (country_binding(), GroupByMetricParameter()),
        (
            BoundGroupByParameter(
                "metric_key",
                (
                    MetricGroupByBinding("sales_amount", GroupByMetricParameter()),
                    MetricGroupByBinding("refund_amount", GroupByMetricParameter()),
                ),
            ),
        ),
    )
    for inputs in input_cases:
        with pytest.raises(InvalidQueryException, match="group-by-metric"):
            bound_parser.parse_and_validate_query(metric_names=["sales_amount", "refund_amount"], bound_group_by=inputs)


@pytest.mark.parametrize("ordering", ["original", "alias", "structured"])
def test_metric_ordering_strips_only_output_alias(bound_parser: MetricFlowQueryParser, ordering: str) -> None:
    """Match aliases but order the computation spec, retaining the requested output alias and filters."""
    metric = MetricParameter("sales_amount", alias="total_sales")
    parsed = bound_parser.parse_and_validate_query(
        metrics=[metric],
        bound_group_by=(
            BoundGroupByParameter(
                "country", (MetricGroupByBinding("sales_amount", DimensionOrEntityParameter("buyer__country")),)
            ),
        ),
        order_by_names=["-sales_amount" if ordering == "original" else "-total_sales"]
        if ordering != "structured"
        else None,
        order_by=[OrderByParameter(metric, descending=True)] if ordering == "structured" else None,
        where_constraint_strs=["{{ Dimension('market__region') }} = 'west'"],
    )
    output_spec = parsed.query_spec.metric_specs[0]
    order_spec = parsed.query_spec.order_by_specs[0]
    assert output_spec.alias == "total_sales"
    bound = parsed.query_spec.bound_query_spec
    assert bound is not None
    locations = {
        resolution.lookup_key.filter_location.location_type
        for resolution in bound.metric_bindings[0].source_query_spec.filter_spec_resolution_lookup.spec_resolutions
    }
    assert {WhereFilterLocationType.QUERY, WhereFilterLocationType.METRIC} <= locations
    assert order_spec.instance_spec == output_spec.with_alias(None)
    assert order_spec.descending
