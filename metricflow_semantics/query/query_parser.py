from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass, replace
from typing import List, Optional, Sequence, Tuple, Union, cast

from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.filters.time_constraint import TimeRangeConstraint
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.naming.dunder_scheme import DunderNamingScheme
from metricflow_semantics.naming.metric_scheme import MetricNamingScheme
from metricflow_semantics.naming.naming_scheme import QueryItemLocation
from metricflow_semantics.naming.object_builder_scheme import ObjectBuilderNamingScheme
from metricflow_semantics.protocols.query_parameter import (
    GroupByQueryParameter,
    MetricQueryParameter,
    OrderByQueryParameter,
    SavedQueryParameter,
)
from metricflow_semantics.query.bound_query_resolver import BoundQueryResolver, is_bound_parameter
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_pattern_factory import (
    DefaultWhereFilterPatternFactory,
    WhereFilterPatternFactory,
)
from metricflow_semantics.query.group_by_item.group_by_item_resolver import GroupByItemResolver
from metricflow_semantics.query.group_by_item.resolution_dag.dag import GroupByItemResolutionDag
from metricflow_semantics.query.issues.issues_base import MetricFlowQueryResolutionIssueSet
from metricflow_semantics.query.issues.parsing.string_input_parsing_issue import StringInputParsingIssue
from metricflow_semantics.query.query_resolution import InputToIssueSetMapping, InputToIssueSetMappingItem
from metricflow_semantics.query.query_resolver import MetricFlowQueryResolver
from metricflow_semantics.query.resolver_inputs.base_resolver_inputs import MetricFlowQueryResolverInput
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import (
    InvalidStringInput,
    ResolverInputForApplyGroupBy,
    ResolverInputForGroupByItem,
    ResolverInputForLimit,
    ResolverInputForMetric,
    ResolverInputForMinMaxOnly,
    ResolverInputForOrderByItem,
    ResolverInputForQuery,
    ResolverInputForQueryLevelWhereFilterIntersection,
)
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByInput
from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.specs.instance_spec import InstanceSpec
from metricflow_semantics.specs.patterns.metric_time_pattern import MetricTimePattern
from metricflow_semantics.specs.patterns.minimum_time_grain import MinimumTimeGrainPattern
from metricflow_semantics.specs.patterns.none_date_part import NoneDatePartPattern
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter, MetricParameter
from metricflow_semantics.specs.query_spec import InputSpecOrder, MetricFlowQuerySpec
from metricflow_semantics.specs.spec_set import group_specs_by_type
from metricflow_semantics.specs.time_dimension_spec import TimeDimensionSpec
from metricflow_semantics.time.dateutil_adjuster import DateutilTimePeriodAdjuster
from metricflow_semantics.toolkit.assert_one_arg import assert_at_most_one_arg_set
from metricflow_semantics.toolkit.mf_logging.lazy_formattable import LazyFormat
from metricflow_semantics.toolkit.mf_logging.pretty_print import mf_pformat
from metricflow_semantics.toolkit.performance_helpers import mf_log_duration
from metricflow_semantics.toolkit.string_helpers import mf_indent

from metricflow_semantic_interfaces.implementations.filters.where_filter import (
    PydanticWhereFilter,
    PydanticWhereFilterIntersection,
)
from metricflow_semantic_interfaces.parsing.text_input.ti_description import QueryItemType
from metricflow_semantic_interfaces.parsing.where_filter.jinja_object_parser import JinjaObjectParser
from metricflow_semantic_interfaces.protocols import SavedQuery
from metricflow_semantic_interfaces.protocols.where_filter import WhereFilter
from metricflow_semantic_interfaces.references import SemanticModelReference
from metricflow_semantic_interfaces.type_enums import TimeGranularity

logger = logging.getLogger(__name__)


class MetricFlowQueryParser:
    """Parse input objects from the user into a metric query specification.

    Input objects are converted into *ResolverInput objects and then passed to the query resolver. The query resolver
    returns concrete specs corresponding to the request input / issues with query resolution.

    TODO: Add fuzzy match results.
    """

    def __init__(  # noqa: D107
        self,
        semantic_manifest_lookup: SemanticManifestLookup,
        where_filter_pattern_factory: WhereFilterPatternFactory = DefaultWhereFilterPatternFactory(),
    ) -> None:
        self._manifest_lookup = semantic_manifest_lookup
        # 命名规则实例由各个输入共用；每个输入另建 ResolverInput，并不各建一个解析器。
        # 指标先尝试普通名称；分组先尝试 Dimension(...) 等表达式，再尝试双下划线名称。
        self._metric_naming_schemes = (MetricNamingScheme(), ObjectBuilderNamingScheme())
        self._group_by_item_naming_schemes = (ObjectBuilderNamingScheme(), DunderNamingScheme())
        self._where_filter_pattern_factory = where_filter_pattern_factory
        self._time_period_adjuster = DateutilTimePeriodAdjuster()

    def parse_and_validate_saved_query(
        self,
        saved_query_parameter: SavedQueryParameter,
        where_filters: Optional[Sequence[WhereFilter]] = None,
        limit: Optional[int] = None,
        time_constraint_start: Optional[datetime.datetime] = None,
        time_constraint_end: Optional[datetime.datetime] = None,
        order_by_names: Optional[Sequence[str]] = None,
        order_by_parameters: Optional[Sequence[OrderByQueryParameter]] = None,
        apply_group_by: bool = True,
    ) -> ParseQueryResult:
        """Parse and validate a query using parameters from a pre-defined / saved query.

        Additional parameters act in conjunction with the parameters in the saved query.
        """
        saved_query = self._get_saved_query(saved_query_parameter)

        # Merge interface could streamline this.
        parsed_where_filters: List[WhereFilter] = []
        if saved_query.query_params.where is not None:
            parsed_where_filters.extend(saved_query.query_params.where.where_filters)
        if where_filters is not None:
            parsed_where_filters.extend(where_filters)

        # Order by and limit passed into the query directly should override those in the YAML.
        if order_by_names is None and order_by_parameters is None:
            order_by_names = saved_query.query_params.order_by
        if limit is None:
            limit = saved_query.query_params.limit

        return self.parse_and_validate_query(
            metric_names=saved_query.query_params.metrics,
            metrics=None,
            group_by_names=saved_query.query_params.group_by,
            group_by=None,
            where_constraints=parsed_where_filters,
            where_constraint_strs=None,
            time_constraint_start=time_constraint_start,
            time_constraint_end=time_constraint_end,
            limit=limit,
            order_by_names=order_by_names,
            order_by=order_by_parameters,
            min_max_only=False,
            apply_group_by=apply_group_by,
        )

    def _get_saved_query(self, saved_query_parameter: SavedQueryParameter) -> SavedQuery:
        matching_saved_queries = [
            saved_query
            for saved_query in self._manifest_lookup.semantic_manifest.saved_queries
            if saved_query.name == saved_query_parameter.name
        ]

        if len(matching_saved_queries) != 1:
            known_saved_query_names = sorted(
                saved_query.name for saved_query in self._manifest_lookup.semantic_manifest.saved_queries
            )
            raise InvalidQueryException(
                f"Did not find saved query `{saved_query_parameter.name}` in known saved queries:\n"
                f"{mf_pformat(known_saved_query_names)}"
            )

        return matching_saved_queries[0]

    @staticmethod
    def _get_smallest_requested_metric_time_granularity(
        time_dimension_specs: Sequence[TimeDimensionSpec],
    ) -> Optional[TimeGranularity]:
        matching_specs: Sequence[InstanceSpec] = time_dimension_specs

        for pattern_to_apply in (
            MetricTimePattern(),
            MinimumTimeGrainPattern(),
            NoneDatePartPattern(),
        ):
            matching_specs = pattern_to_apply.match(matching_specs)
        # The conversion below is awkward and needs some more thought.
        time_dimension_specs = group_specs_by_type(matching_specs).time_dimension_specs
        if len(time_dimension_specs) == 0:
            return None

        assert (
            len(time_dimension_specs) == 1
        ), f"Bug with MinimumTimeGrainPattern - should have returned exactly 1 spec but got {time_dimension_specs}"

        return time_dimension_specs[0].base_granularity

    def _adjust_time_constraint(
        self,
        resolution_dag: GroupByItemResolutionDag,
        time_dimension_specs_in_query: Sequence[TimeDimensionSpec],
        time_constraint: TimeRangeConstraint,
    ) -> TimeRangeConstraint:
        """Change the time range so that the ends are at the ends of the requested time granularity windows.

        e.g. [2020-01-15, 2020-2-15] with MONTH granularity -> [2020-01-01, 2020-02-29]
        """
        metric_time_granularity = MetricFlowQueryParser._get_smallest_requested_metric_time_granularity(
            time_dimension_specs_in_query
        )
        if metric_time_granularity is None:
            # This indicates there were no metric time specs in the query, so use smallest available granularity for metric_time.
            group_by_item_resolver = GroupByItemResolver(
                manifest_lookup=self._manifest_lookup,
                resolution_dag=resolution_dag,
            )
            metric_time_granularity = group_by_item_resolver.resolve_min_metric_time_grain()

        return self._time_period_adjuster.expand_time_constraint_to_fill_granularity(
            time_constraint=time_constraint,
            granularity=metric_time_granularity,
        )

    def _parse_order_by_names(
        self,
        order_by_names: Sequence[str],
    ) -> Sequence[ResolverInputForOrderByItem]:
        resolver_inputs: List[ResolverInputForOrderByItem] = []

        for order_by_name in order_by_names:
            possible_inputs: List[Union[ResolverInputForMetric, ResolverInputForGroupByItem]] = []
            descending = False
            if order_by_name[0] == "-":
                descending = True
                order_by_name_without_prefix = order_by_name[1:]
            else:
                order_by_name_without_prefix = order_by_name

            # Aside from the string syntax parsed above, object is the only naming scheme that supports `descending`.
            # Parse objects here to determine `descending` value before moving on to the other naming schemes.
            object_builder_scheme = ObjectBuilderNamingScheme()
            if object_builder_scheme.input_str_follows_scheme(
                order_by_name_without_prefix,
                semantic_manifest_lookup=self._manifest_lookup,
                query_item_location=QueryItemLocation.ORDER_BY,
            ):
                call_parameter_sets = JinjaObjectParser.parse_call_parameter_sets(
                    where_sql_template="{{ " + order_by_name_without_prefix + " }}",
                    custom_granularity_names=self._manifest_lookup.semantic_model_lookup.custom_granularity_names,
                    query_item_location=QueryItemLocation.ORDER_BY,
                )
                if len(call_parameter_sets.dimension_call_parameter_sets) > 0:
                    for dimension_call_parameter_set in call_parameter_sets.dimension_call_parameter_sets:
                        query_item_type = QueryItemType.DIMENSION
                        if dimension_call_parameter_set.descending is not None:
                            descending = dimension_call_parameter_set.descending
                elif len(call_parameter_sets.time_dimension_call_parameter_sets) > 0:
                    for time_dimension_call_parameter_set in call_parameter_sets.time_dimension_call_parameter_sets:
                        query_item_type = QueryItemType.TIME_DIMENSION
                        if time_dimension_call_parameter_set.descending is not None:
                            descending = time_dimension_call_parameter_set.descending
                elif len(call_parameter_sets.entity_call_parameter_sets) > 0:
                    for entity_call_parameter_set in call_parameter_sets.entity_call_parameter_sets:
                        query_item_type = QueryItemType.ENTITY
                        if entity_call_parameter_set.descending is not None:
                            descending = entity_call_parameter_set.descending
                elif len(call_parameter_sets.metric_call_parameter_sets) > 0:
                    for metric_call_parameter_set in call_parameter_sets.metric_call_parameter_sets:
                        query_item_type = QueryItemType.METRIC
                        if metric_call_parameter_set.descending is not None:
                            descending = metric_call_parameter_set.descending

                spec_pattern = object_builder_scheme.spec_pattern(
                    order_by_name_without_prefix,
                    semantic_manifest_lookup=self._manifest_lookup,
                    query_item_location=QueryItemLocation.ORDER_BY,
                )
                if query_item_type == QueryItemType.METRIC:
                    possible_inputs.append(
                        ResolverInputForMetric(
                            input_obj=order_by_name,
                            naming_scheme=object_builder_scheme,
                            spec_pattern=spec_pattern,
                        )
                    )
                else:
                    possible_inputs.append(
                        ResolverInputForGroupByItem(
                            input_obj=order_by_name,
                            input_obj_naming_scheme=object_builder_scheme,
                            spec_pattern=spec_pattern,
                        )
                    )
            else:
                for group_by_item_naming_scheme in set(self._group_by_item_naming_schemes).difference(
                    {object_builder_scheme}
                ):
                    if group_by_item_naming_scheme.input_str_follows_scheme(
                        order_by_name_without_prefix,
                        semantic_manifest_lookup=self._manifest_lookup,
                        query_item_location=QueryItemLocation.ORDER_BY,
                    ):
                        spec_pattern = group_by_item_naming_scheme.spec_pattern(
                            order_by_name_without_prefix,
                            semantic_manifest_lookup=self._manifest_lookup,
                            query_item_location=QueryItemLocation.ORDER_BY,
                        )
                        possible_inputs.append(
                            ResolverInputForGroupByItem(
                                input_obj=order_by_name,
                                input_obj_naming_scheme=group_by_item_naming_scheme,
                                spec_pattern=spec_pattern,
                            )
                        )

                for metric_naming_scheme in set(self._metric_naming_schemes).difference({object_builder_scheme}):
                    if metric_naming_scheme.input_str_follows_scheme(
                        order_by_name_without_prefix,
                        semantic_manifest_lookup=self._manifest_lookup,
                        query_item_location=QueryItemLocation.ORDER_BY,
                    ):
                        spec_pattern = metric_naming_scheme.spec_pattern(
                            order_by_name_without_prefix,
                            semantic_manifest_lookup=self._manifest_lookup,
                            query_item_location=QueryItemLocation.ORDER_BY,
                        )
                        possible_inputs.append(
                            ResolverInputForMetric(
                                input_obj=order_by_name,
                                naming_scheme=metric_naming_scheme,
                                spec_pattern=spec_pattern,
                            )
                        )

            resolver_inputs.append(
                ResolverInputForOrderByItem(
                    input_obj=order_by_name,
                    possible_inputs=tuple(possible_inputs),
                    descending=descending,
                )
            )

        return resolver_inputs

    def _parse_order_by(
        self,
        order_by: Sequence[OrderByQueryParameter],
    ) -> Sequence[ResolverInputForOrderByItem]:
        return tuple(
            order_by_query_parameter.query_resolver_input(semantic_manifest_lookup=self._manifest_lookup)
            for order_by_query_parameter in order_by
        )

    @staticmethod
    def generate_error_message(
        input_to_issue_set: InputToIssueSetMapping,
    ) -> Optional[str]:
        """Create an error message that formats the inputs / issues."""
        lines: List[str] = ["Got error(s) during query resolution."]
        issue_counter = 0

        for item in input_to_issue_set.items:
            resolver_input = item.resolver_input
            issue_set = item.issue_set

            if not issue_set.has_errors:
                continue

            for error_issue in issue_set.errors:
                issue_counter += 1
                lines.append(f"\nError #{issue_counter}:")
                issue_set_lines: List[str] = [
                    "Message:\n",
                    mf_indent(error_issue.ui_description(resolver_input)),
                ]
                resolver_input_description = resolver_input.ui_description
                if len(resolver_input_description) > 0:
                    issue_set_lines.extend(
                        (
                            "\nQuery Input:\n",
                            mf_indent(resolver_input.ui_description),
                        )
                    )

                if len(error_issue.query_resolution_path.resolution_path_nodes) > 0:
                    issue_set_lines.extend(
                        [
                            "\nIssue Location:\n",
                            mf_indent(error_issue.query_resolution_path.ui_description),
                        ]
                    )

                lines.extend(mf_indent(issue_set_line) for issue_set_line in issue_set_lines)

        return "\n".join(lines)

    def _raise_exception_if_there_are_errors(
        self,
        input_to_issue_set: InputToIssueSetMapping,
    ) -> None:
        if not input_to_issue_set.merged_issue_set.has_errors:
            return

        raise InvalidQueryException(self.generate_error_message(input_to_issue_set=input_to_issue_set))

    @mf_log_duration()
    def parse_and_validate_query(
        self,
        metric_names: Optional[Sequence[str]] = None,
        metrics: Optional[Sequence[MetricQueryParameter]] = None,
        group_by_names: Optional[Sequence[str]] = None,
        group_by: Optional[Tuple[GroupByQueryParameter, ...]] = None,
        limit: Optional[int] = None,
        time_constraint_start: Optional[datetime.datetime] = None,
        time_constraint_end: Optional[datetime.datetime] = None,
        where_constraints: Optional[Sequence[WhereFilter]] = None,
        where_constraint_strs: Optional[Sequence[str]] = None,
        order_by_names: Optional[Sequence[str]] = None,
        order_by: Optional[Sequence[OrderByQueryParameter]] = None,
        min_max_only: bool = False,
        apply_group_by: bool = True,
        bound_group_by: tuple[BoundGroupByInput, ...] | None = None,
    ) -> ParseQueryResult:
        """Parse the query into spec objects, validating them in the process.

        e.g. make sure that the given metric is a valid metric name.
        """
        if bound_group_by is not None:
            if not metric_names and not metrics:
                raise InvalidQueryException("bound_group_by does not support distinct / dimension-values queries")
            if group_by_names is not None or group_by is not None:
                raise InvalidQueryException("bound_group_by is mutually exclusive with group_by_names / group_by")
            if min_max_only or not apply_group_by:
                raise InvalidQueryException("bound_group_by does not support min_max_only or apply_group_by=False")
            assert_at_most_one_arg_set(order_by_names=order_by_names, order_by=order_by)
            resolver = BoundQueryResolver(self._manifest_lookup)
            resolver.validate_parameter_modes(bound_group_by)
            shared_parameters = tuple(
                cast(GroupByQueryParameter, item) for item in bound_group_by if not is_bound_parameter(item)
            )
            # Shared fields and WHERE must resolve across all metrics. Time-shape requirements are
            # checked below against every complete root, including time supplied only through bindings.
            base = self._parse_and_validate_query(
                metric_names=metric_names,
                metrics=metrics,
                group_by=shared_parameters,
                where_constraints=where_constraints,
                where_constraint_strs=where_constraint_strs,
                limit=limit,
                shared_scope_only=True,
                deduplicate_specs=True,
            )
            resolver.validate_bindings(base.query_spec, bound_group_by)
            source_results = []
            for metric_spec in base.query_spec.metric_specs:
                source_parameters = resolver.source_parameters(bound_group_by, metric_spec.element_name)
                try:
                    source_result = self._parse_and_validate_query(
                        metrics=(MetricParameter(metric_spec.element_name, alias=metric_spec.alias),),
                        group_by=source_parameters,
                        where_constraints=where_constraints,
                        where_constraint_strs=where_constraint_strs,
                        time_constraint_start=time_constraint_start,
                        time_constraint_end=time_constraint_end,
                        deduplicate_specs=True,
                    )
                except InvalidQueryException as exc:
                    raise InvalidQueryException(
                        f"bound_group_by metric {metric_spec.element_name!r}, sources {source_parameters!r}: {exc}"
                    ) from exc
                source_results.append(source_result)
            bound_spec = resolver.resolve(
                base.query_spec, bound_group_by, tuple(result.query_spec for result in source_results)
            )
            query_spec = replace(
                base.query_spec,
                dimension_specs=(),
                time_dimension_specs=(),
                entity_specs=(),
                group_by_metric_specs=(),
                output_value_mapping_specs=(),
                bound_query_spec=bound_spec,
                order_by_specs=resolver.resolve_order_by(base.query_spec, bound_spec, order_by_names, order_by),
                input_spec_order=InputSpecOrder(
                    group_by_item_specs=bound_spec.output_keys, metric_specs=base.query_spec.metric_specs
                ),
            )
            return ParseQueryResult(
                query_spec=query_spec,
                queried_semantic_models=tuple(
                    sorted({model for result in (base, *source_results) for model in result.queried_semantic_models})
                ),
            )
        return self._parse_and_validate_query(
            metric_names=metric_names,
            metrics=metrics,
            group_by_names=group_by_names,
            group_by=group_by,
            limit=limit,
            time_constraint_start=time_constraint_start,
            time_constraint_end=time_constraint_end,
            where_constraints=where_constraints,
            where_constraint_strs=where_constraint_strs,
            order_by_names=order_by_names,
            order_by=order_by,
            min_max_only=min_max_only,
            apply_group_by=apply_group_by,
        )

    def _parse_and_validate_query(
        self,
        metric_names: Optional[Sequence[str]] = None,
        metrics: Optional[Sequence[MetricQueryParameter]] = None,
        group_by_names: Optional[Sequence[str]] = None,
        group_by: Optional[Tuple[GroupByQueryParameter, ...]] = None,
        limit: Optional[int] = None,
        time_constraint_start: Optional[datetime.datetime] = None,
        time_constraint_end: Optional[datetime.datetime] = None,
        where_constraints: Optional[Sequence[WhereFilter]] = None,
        where_constraint_strs: Optional[Sequence[str]] = None,
        order_by_names: Optional[Sequence[str]] = None,
        order_by: Optional[Sequence[OrderByQueryParameter]] = None,
        min_max_only: bool = False,
        apply_group_by: bool = True,
        shared_scope_only: bool = False,
        deduplicate_specs: bool = False,
    ) -> ParseQueryResult:
        """Parse the query into spec objects, validating them in the process.

        e.g. make sure that the given metric is a valid metric name.
        """
        if min_max_only and (metric_names or metrics):
            raise InvalidQueryException("Cannot use min_max_only param for queries with metrics.")
        # 同一种输入只能选一种表达方式，例如指标名称列表与指标参数对象不能同时传。
        assert_at_most_one_arg_set(metric_names=metric_names, metrics=metrics)
        assert_at_most_one_arg_set(group_by_names=group_by_names, group_by=group_by)
        assert_at_most_one_arg_set(order_by_names=order_by_names, order_by=order_by)
        assert_at_most_one_arg_set(where_constraints=where_constraints, where_constraint_strs=where_constraint_strs)

        # 未传入的可遍历参数统一为空序列，后面可以直接进入循环。
        metric_names = metric_names or ()
        metrics = metrics or ()

        group_by_names = group_by_names or ()
        group_by = group_by or ()

        order_by_names = order_by_names or ()
        order_by = order_by or ()

        input_to_issue_set_mapping_item: List[InputToIssueSetMappingItem] = []

        resolver_inputs_for_metrics: List[ResolverInputForMetric] = []
        # 只遍历本次请求的指标。第九个用例只有 gross_revenue，不遍历 manifest 的所有指标。
        for metric_name in metric_names:
            resolver_input_for_metric: Optional[MetricFlowQueryResolverInput] = None
            # 找到能识别输入形式的规则；此处尚未确认这个指标在 manifest 中存在。
            for metric_naming_scheme in self._metric_naming_schemes:
                if metric_naming_scheme.input_str_follows_scheme(
                    metric_name, semantic_manifest_lookup=self._manifest_lookup
                ):
                    # 保存原始输入、命名规则和匹配条件，供后面的 Resolver 查找具体 MetricSpec。
                    resolver_input_for_metric = ResolverInputForMetric(
                        input_obj=metric_name,
                        naming_scheme=metric_naming_scheme,
                        spec_pattern=metric_naming_scheme.spec_pattern(
                            metric_name, semantic_manifest_lookup=self._manifest_lookup
                        ),
                    )
                    resolver_inputs_for_metrics.append(resolver_input_for_metric)
                    # 仅退出命名规则循环；外层仍会继续处理下一个请求指标。
                    break
            if resolver_input_for_metric is None:
                resolver_input_for_metric = InvalidStringInput(metric_name)
                input_to_issue_set_mapping_item.append(
                    InputToIssueSetMappingItem(
                        resolver_input=resolver_input_for_metric,
                        issue_set=MetricFlowQueryResolutionIssueSet.from_issue(
                            StringInputParsingIssue.from_parameters(
                                input_str=metric_name,
                            )
                        ),
                    )
                )

        for metric_query_parameter in metrics:
            resolver_inputs_for_metrics.append(
                metric_query_parameter.query_resolver_input(semantic_manifest_lookup=self._manifest_lookup)
            )

        # 每个分组输入各建一个描述对象。这里只收集，不在此处去重或规划 JOIN。
        resolver_inputs_for_group_by_items: List[ResolverInputForGroupByItem] = []
        for group_by_name in group_by_names:
            # 每处理一个新名称，都重新开始寻找适用的命名规则。
            resolver_input_for_group_by_item: Optional[MetricFlowQueryResolverInput] = None
            for group_by_item_naming_scheme in self._group_by_item_naming_schemes:
                if group_by_item_naming_scheme.input_str_follows_scheme(
                    group_by_name, semantic_manifest_lookup=self._manifest_lookup
                ):
                    # 例如 order_line__order_status 拆成实体路径 order_line 和维度名 order_status。
                    # 这一步得到匹配条件；维度是否存在、能否用于当前指标，要交给 Resolver 校验。
                    spec_pattern = group_by_item_naming_scheme.spec_pattern(
                        group_by_name, semantic_manifest_lookup=self._manifest_lookup
                    )
                    resolver_input_for_group_by_item = ResolverInputForGroupByItem(
                        input_obj=group_by_name,
                        input_obj_naming_scheme=group_by_item_naming_scheme,
                        spec_pattern=spec_pattern,
                    )
                    resolver_inputs_for_group_by_items.append(resolver_input_for_group_by_item)
                    break
            if resolver_input_for_group_by_item is None:
                resolver_input_for_group_by_item = InvalidStringInput(group_by_name)
                input_to_issue_set_mapping_item.append(
                    InputToIssueSetMappingItem(
                        resolver_input=resolver_input_for_group_by_item,
                        issue_set=MetricFlowQueryResolutionIssueSet.from_issue(
                            StringInputParsingIssue.from_parameters(
                                input_str=group_by_name,
                            )
                        ),
                    )
                )

            logger.debug(
                LazyFormat(
                    lambda: "Converted group-by-item input:\n"
                    + mf_indent(f"Input: {repr(group_by_name)}")
                    + "\n"
                    + mf_indent(f"Resolver Input: {mf_pformat(resolver_input_for_group_by_item)}")
                )
            )

        for group_by_parameter in group_by:
            resolver_input_for_group_by_parameter = group_by_parameter.query_resolver_input(
                semantic_manifest_lookup=self._manifest_lookup
            )
            resolver_inputs_for_group_by_items.append(resolver_input_for_group_by_parameter)
            logger.debug(
                LazyFormat(
                    lambda: "Converted group-by-item input:\n"
                    + mf_indent(f"Input: {repr(group_by_parameter)}")
                    + "\n"
                    + mf_indent(f"Resolver Input: {mf_pformat(resolver_input_for_group_by_parameter)}")
                )
            )

        # WHERE 是 SQL 模板，不按整个字符串尝试前面的命名规则。
        # {{ Dimension(...) }} 等引用让后续规划知道过滤需要哪些维度或实体。
        where_filters: List[PydanticWhereFilter] = []

        if where_constraints is not None:
            where_filters.extend(
                [
                    PydanticWhereFilter(where_sql_template=constraint.where_sql_template)
                    for constraint in where_constraints
                ]
            )
        if where_constraint_strs is not None:
            where_filters.extend(
                [
                    PydanticWhereFilter(where_sql_template=where_constraint_str)
                    for where_constraint_str in where_constraint_strs
                ]
            )

        # Intersection 表示各条件同时成立（AND）。这里只组合模板，还未渲染 WHERE SQL。
        # QueryLevel 标记这些条件来自本次查询，以便与指标定义里的内置过滤区分。
        resolver_input_for_filter = ResolverInputForQueryLevelWhereFilterIntersection(
            where_filter_intersection=PydanticWhereFilterIntersection(where_filters=where_filters)
        )

        # 创建真正的解析器：用 manifest 查找语义对象，用过滤匹配工厂处理模板中的引用。
        # 当前请求尚未传给它，实际入口是后面的 resolve_query()。
        query_resolver = MetricFlowQueryResolver(
            manifest_lookup=self._manifest_lookup, where_filter_pattern_factory=self._where_filter_pattern_factory
        )

        # 汇总两种排序输入；第九个用例未传排序参数，结果仍为空列表。
        resolver_inputs_for_order_by: List[ResolverInputForOrderByItem] = []
        resolver_inputs_for_order_by.extend(self._parse_order_by_names(order_by_names=order_by_names))
        resolver_inputs_for_order_by.extend(self._parse_order_by(order_by=order_by))

        # 包装查询选项；此处只记录参数，不生成 LIMIT 或 GROUP BY。
        resolver_input_for_limit = ResolverInputForLimit(limit=limit)
        resolver_input_for_min_max_only = ResolverInputForMinMaxOnly(min_max_only=min_max_only)
        resolver_input_for_apply_group_by = ResolverInputForApplyGroupBy(apply_group_by=apply_group_by)

        # 汇总整份查询的解析输入。tuple() 只把列表转成元组，不执行语义解析。
        # 前面已识别输入格式；接下来才结合 manifest 确认具体 Spec 及查询是否合法。
        resolver_input_for_query = ResolverInputForQuery(
            metric_inputs=tuple(resolver_inputs_for_metrics),
            group_by_item_inputs=tuple(resolver_inputs_for_group_by_items),
            order_by_item_inputs=tuple(resolver_inputs_for_order_by),
            limit_input=resolver_input_for_limit,
            filter_input=resolver_input_for_filter,
            min_max_only=resolver_input_for_min_max_only,
            apply_group_by=resolver_input_for_apply_group_by,
        )

        logger.debug(
            LazyFormat(lambda: "Resolver input for query is:\n" + mf_indent(mf_pformat(resolver_input_for_query)))
        )

        # 返回结果同时包含 QuerySpec、解析过程信息和输入问题；此时还没有数据流计划或 SQL。
        query_resolution = query_resolver.resolve_query(
            resolver_input_for_query, shared_scope_only=shared_scope_only, deduplicate_specs=deduplicate_specs
        )

        logger.debug(LazyFormat("Resolved query", query_resolution=query_resolution))

        self._raise_exception_if_there_are_errors(
            input_to_issue_set=query_resolution.input_to_issue_set.merge(
                InputToIssueSetMapping(tuple(input_to_issue_set_mapping_item))
            ),
        )

        # checked_query_spec 确认无解析问题且结果存在，再取出供 Builder 使用的查询规格。
        query_spec = query_resolution.checked_query_spec
        assert query_resolution.resolution_dag is not None
        # 只有显式传入时间边界才补齐、调整范围；第九个用例会跳过此分支。
        if time_constraint_start is not None or time_constraint_end is not None:
            if time_constraint_start is None:
                time_constraint_start = TimeRangeConstraint.ALL_TIME_BEGIN()
                logger.debug(
                    LazyFormat(lambda: f"time_constraint_start was None, so it was set to {time_constraint_start}")
                )
            if time_constraint_end is None:
                time_constraint_end = TimeRangeConstraint.ALL_TIME_END()
                logger.debug(
                    LazyFormat(lambda: f"time_constraint_end was None, so it was set to {time_constraint_end}")
                )

            time_constraint = TimeRangeConstraint(
                start_time=time_constraint_start,
                end_time=time_constraint_end,
            )

            time_constraint = self._adjust_time_constraint(
                resolution_dag=query_resolution.resolution_dag,
                time_dimension_specs_in_query=query_spec.time_dimension_specs,
                time_constraint=time_constraint,
            )
            logger.debug(LazyFormat(lambda: f"Time constraint after adjustment is: {time_constraint}"))

            return ParseQueryResult(
                query_spec=query_spec.with_time_range_constraint(time_constraint),
                queried_semantic_models=query_resolution.queried_semantic_models,
            )

        return ParseQueryResult(
            query_spec=query_spec,
            queried_semantic_models=query_resolution.queried_semantic_models,
        )

    def build_query_spec_for_group_by_metric_source_node(
        self, group_by_metric_spec: GroupByMetricSpec
    ) -> MetricFlowQuerySpec:
        """Query spec that can be used to build a source node for this spec in the DataflowPlanBuilder."""
        return self.parse_and_validate_query(
            metrics=(MetricParameter(group_by_metric_spec.reference.element_name),),
            group_by=(DimensionOrEntityParameter(group_by_metric_spec.metric_subquery_entity_spec.dunder_name),),
        ).query_spec


@dataclass(frozen=True)
class ParseQueryResult:
    """Result of parsing a MetricFlow query."""

    query_spec: MetricFlowQuerySpec
    queried_semantic_models: Tuple[SemanticModelReference, ...]
