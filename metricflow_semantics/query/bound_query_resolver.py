from __future__ import annotations

import logging
import re
from dataclasses import replace
from typing import Optional, Sequence, TypeGuard, cast

from metricflow_semantics.errors.error_classes import InvalidQueryException, MetricFlowInternalError
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.protocols.query_parameter import GroupByQueryParameter, OrderByQueryParameter
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_location import (
    WhereFilterLocation,
    WhereFilterLocationType,
)
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_spec_lookup import ResolvedSpecLookUpKey
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import ResolverInputForGroupByItem
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByInput, BoundGroupByParameter
from metricflow_semantics.specs.bound_output_key_spec import BoundOutputKeySpec
from metricflow_semantics.specs.bound_query_spec import BoundKeySource, BoundMetricSpec, BoundQuerySpec
from metricflow_semantics.specs.instance_spec import InstanceSpec, LinkableInstanceSpec
from metricflow_semantics.specs.order_by_spec import OrderBySpec
from metricflow_semantics.specs.patterns.entity_link_pattern import EntityLinkPattern, ParameterSetField
from metricflow_semantics.specs.patterns.typed_patterns import GroupByMetricPattern
from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec
from metricflow_semantics.specs.spec_set import group_spec_by_type

logger = logging.getLogger(__name__)


def is_bound_parameter(parameter: BoundGroupByInput) -> TypeGuard[BoundGroupByParameter]:
    """Distinguish the explicit binding record from native parameter protocols."""
    return type(parameter) is BoundGroupByParameter


class BoundQueryResolver:
    """Assemble public slots from specs already resolved by the native query resolver."""

    def __init__(self, manifest_lookup: SemanticManifestLookup) -> None:  # noqa: D107
        self._manifest_lookup = manifest_lookup

    def validate_parameter_modes(self, bound_group_by: tuple[BoundGroupByInput, ...]) -> None:
        """Reject unsupported group-by-metric patterns before native path resolution."""
        for item in bound_group_by:
            parameters = (
                tuple(binding.parameter for binding in item.bindings)
                if is_bound_parameter(item)
                else (cast(GroupByQueryParameter, item),)
            )
            for parameter in parameters:
                pattern = parameter.query_resolver_input(self._manifest_lookup).spec_pattern
                if issubclass(type(pattern), GroupByMetricPattern):
                    raise InvalidQueryException("bound_group_by does not support group-by-metric")

    @staticmethod
    def validate_bindings(base_query_spec: MetricFlowQuerySpec, bound_group_by: tuple[BoundGroupByInput, ...]) -> None:
        """Validate normalized metric coverage without silently overwriting duplicates."""
        metric_names = {spec.element_name for spec in base_query_spec.metric_specs}
        if not metric_names:
            raise InvalidQueryException("bound_group_by does not support distinct / dimension-values queries")
        if not any(is_bound_parameter(item) for item in bound_group_by):
            raise InvalidQueryException("bound_group_by must contain at least one binding")
        for item in bound_group_by:
            if not is_bound_parameter(item):
                continue
            # Public output identifiers are portable lower-case names, e.g. country or sales_month.
            if re.fullmatch(r"[a-z][a-z0-9_]{0,62}", item.name) is None:
                raise InvalidQueryException(f"Invalid bound output name: {item.name!r}")
            names = [binding.metric_name.lower() for binding in item.bindings]
            if len(names) != len(set(names)):
                raise InvalidQueryException(f"Duplicate metric binding for output {item.name!r}: {names}")
            if set(names) != metric_names:
                raise InvalidQueryException(
                    f"Output {item.name!r} requires exactly the requested metrics; "
                    f"missing={sorted(metric_names - set(names))}, extra={sorted(set(names) - metric_names)}"
                )
            for binding in item.bindings:
                if binding.parameter.alias is not None:
                    raise InvalidQueryException(
                        f"Output {item.name!r}, metric {binding.metric_name!r}: source aliases are not supported"
                    )

    @staticmethod
    def source_parameters(
        bound_group_by: tuple[BoundGroupByInput, ...], metric_name: str
    ) -> tuple[GroupByQueryParameter, ...]:
        """Return the complete native grouping inputs for one requested metric."""
        return tuple(
            next(binding.parameter for binding in item.bindings if binding.metric_name.lower() == metric_name)
            if is_bound_parameter(item)
            else cast(GroupByQueryParameter, item)
            for item in bound_group_by
        )

    def _source_spec(self, parameter: GroupByQueryParameter, query_spec: MetricFlowQuerySpec) -> LinkableInstanceSpec:
        resolver_input = parameter.query_resolver_input(self._manifest_lookup)
        candidates = tuple(spec for spec in query_spec.linkable_specs if spec.alias == resolver_input.alias)
        # This only matches already-resolved specs; semantic path selection stays in the native resolver.
        matches = resolver_input.spec_pattern.match(candidates)
        if len(matches) != 1:
            raise InvalidQueryException(f"Expected one resolved source for {parameter!r}; got {matches}")
        return cast(LinkableInstanceSpec, matches[0])

    @staticmethod
    def with_shared_filter_resolution(
        base_query_spec: MetricFlowQuerySpec, source_query_spec: MetricFlowQuerySpec
    ) -> MetricFlowQuerySpec:
        """Keep global QUERY semantics under root keys; retain root metric/input filters."""
        base_location = WhereFilterLocation.for_query(tuple(spec.reference for spec in base_query_spec.metric_specs))
        root_lookup = source_query_spec.filter_spec_resolution_lookup
        resolutions = []
        for root_resolution in root_lookup.spec_resolutions:
            if root_resolution.lookup_key.filter_location.location_type != WhereFilterLocationType.QUERY:
                resolutions.append(root_resolution)
                continue
            global_resolutions = base_query_spec.filter_spec_resolution_lookup.get_spec_resolutions(
                ResolvedSpecLookUpKey(base_location, root_resolution.lookup_key.call_parameter_set)
            )
            if not global_resolutions or any(
                resolution.resolved_spec != global_resolutions[0].resolved_spec for resolution in global_resolutions
            ):
                raise MetricFlowInternalError("Expected one consistent global shared filter resolution")
            # Copy the globally selected field (notably its default time grain), but retain the
            # root's QUERY location and error path. Definition and input filters are never merged.
            resolutions.append(
                replace(root_resolution, resolved_group_by_item_set=global_resolutions[0].resolved_group_by_item_set)
            )
        return replace(
            source_query_spec, filter_spec_resolution_lookup=replace(root_lookup, spec_resolutions=tuple(resolutions))
        )

    def resolve(
        self,
        base_query_spec: MetricFlowQuerySpec,
        bound_group_by: tuple[BoundGroupByInput, ...],
        source_query_specs: tuple[MetricFlowQuerySpec, ...],
    ) -> BoundQuerySpec:
        """Validate source kinds and assemble stable public slots and per-root mappings."""
        self.validate_bindings(base_query_spec, bound_group_by)
        source_rows = tuple(
            tuple(
                self._source_spec(parameter, source_query)
                for parameter in self.source_parameters(bound_group_by, metric_spec.element_name)
            )
            for metric_spec, source_query in zip(base_query_spec.metric_specs, source_query_specs)
        )
        output_keys = []
        output_names = {spec.alias or spec.element_name for spec in base_query_spec.metric_specs}
        output_names.update(spec.element_name for spec in base_query_spec.metric_specs)
        for position, item in enumerate(bound_group_by):
            source_specs = tuple(row[position] for row in source_rows)
            kinds_and_grains = []
            for metric_spec, source_spec in zip(base_query_spec.metric_specs, source_specs):
                spec_set = group_spec_by_type(source_spec)
                if spec_set.group_by_metric_specs:
                    raise InvalidQueryException("bound_group_by does not support group-by-metric")
                grain = None
                if spec_set.time_dimension_specs:
                    kind = "time"
                    grain = spec_set.time_dimension_specs[0].time_granularity_name
                    parameter = self.source_parameters(bound_group_by, metric_spec.element_name)[position]
                    pattern = parameter.query_resolver_input(self._manifest_lookup).spec_pattern
                    if (
                        not issubclass(type(pattern), EntityLinkPattern)
                        or ParameterSetField.TIME_GRANULARITY
                        not in cast(EntityLinkPattern, pattern).parameter_set.fields_to_compare
                        or grain is None
                    ):
                        raise InvalidQueryException(
                            f"Output {item.name!r}, metric {metric_spec.element_name!r}: explicit time grain required"
                        )
                elif spec_set.entity_specs:
                    kind = "entity"
                    if is_bound_parameter(item):
                        raise InvalidQueryException(f"Output {item.name!r}: bound entity sources are not supported")
                else:
                    kind = "categorical"
                kinds_and_grains.append((kind, grain))
            if len(set(kinds_and_grains)) != 1:
                raise InvalidQueryException(f"Output {item.name!r}: source kinds and time grains must agree")
            name = item.name if is_bound_parameter(item) else source_specs[0].alias or source_specs[0].dunder_name
            if name in output_names:
                raise InvalidQueryException(f"Conflicting bound output name: {name!r}")
            output_names.add(name)
            kind, grain = kinds_and_grains[0]
            output_keys.append(BoundOutputKeySpec(element_name=name, position=position, kind=kind, grain=grain))
        keys = tuple(output_keys)
        return BoundQuerySpec(
            output_keys=keys,
            metric_bindings=tuple(
                BoundMetricSpec(
                    metric_spec=metric_spec,
                    source_query_spec=self.with_shared_filter_resolution(base_query_spec, source_query),
                    key_sources=tuple(BoundKeySource(key, source) for key, source in zip(keys, source_row)),
                )
                for metric_spec, source_query, source_row in zip(
                    base_query_spec.metric_specs, source_query_specs, source_rows
                )
            ),
        )

    def resolve_order_by(
        self,
        base_query_spec: MetricFlowQuerySpec,
        bound_query_spec: BoundQuerySpec,
        order_by_names: Optional[Sequence[str]],
        order_by: Optional[Sequence[OrderByQueryParameter]],
    ) -> tuple[OrderBySpec, ...]:
        """Resolve final names locally; structured native inputs match resolved source fields."""
        named_specs: dict[str, InstanceSpec] = {key.element_name: key for key in bound_query_spec.output_keys}
        for metric_spec in base_query_spec.metric_specs:
            named_specs[metric_spec.element_name] = metric_spec
            if metric_spec.alias:
                named_specs[metric_spec.alias] = metric_spec
        result = []
        for name in order_by_names or ():
            spec = named_specs.get(name.removeprefix("-").lower())
            if spec is None:
                raise InvalidQueryException(f"Unknown bound order-by output: {name!r}")
            # Sorting precedes final output aliasing, e.g. total_sales still computes as sales.
            result.append(OrderBySpec(instance_spec=spec.with_alias(None), descending=name.startswith("-")))
        for parameter in order_by or ():
            resolver_input = parameter.query_resolver_input(self._manifest_lookup)
            named_spec = named_specs.get((parameter.order_by.alias or parameter.order_by.name).lower())
            matches: list[InstanceSpec] = []
            for possible_input in resolver_input.possible_inputs:
                matches.extend(
                    possible_input.spec_pattern.match(
                        tuple(
                            spec
                            for spec in base_query_spec.metric_specs
                            if possible_input.alias is None or spec.alias == possible_input.alias
                        )
                    )
                )
                for key in bound_query_spec.output_keys:
                    sources = tuple(
                        binding.key_sources[key.position].source_spec for binding in bound_query_spec.metric_bindings
                    )
                    if all(
                        (possible_input.alias is None or source.alias == possible_input.alias)
                        and possible_input.spec_pattern.matches_any((source,))
                        for source in sources
                    ):
                        matches.append(key)
            if type(named_spec) is BoundOutputKeySpec and parameter.order_by.alias is None:
                if any(type(item) is ResolverInputForGroupByItem for item in resolver_input.possible_inputs):
                    key = named_spec
                    for possible_input in resolver_input.possible_inputs:
                        pattern = possible_input.spec_pattern
                        if issubclass(type(pattern), EntityLinkPattern):
                            fields = cast(EntityLinkPattern, pattern).parameter_set
                            if (
                                fields.time_granularity_name is not None
                                and fields.time_granularity_name.lower() != key.grain
                            ):
                                raise InvalidQueryException(f"Invalid time grain in bound order-by: {parameter!r}")
                            if fields.date_part is not None:
                                raise InvalidQueryException(f"Invalid date part in bound order-by: {parameter!r}")
                    matches = [named_spec]
            matches = list(dict.fromkeys(matches))
            if len(matches) != 1:
                raise InvalidQueryException(f"Unknown or ambiguous bound order-by: {parameter!r}")
            result.append(OrderBySpec(instance_spec=matches[0].with_alias(None), descending=parameter.descending))
        return tuple(dict.fromkeys(result))
