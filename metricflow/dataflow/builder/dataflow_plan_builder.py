from __future__ import annotations

import itertools
import logging
import time
from typing import Dict, FrozenSet, Iterable, List, Optional, Sequence, Set, Tuple, Union

from metricflow_semantics.dag.id_prefix import StaticIdPrefix
from metricflow_semantics.dag.mf_dag import DagId
from metricflow_semantics.errors.custom_grain_not_supported import error_if_not_standard_grain
from metricflow_semantics.errors.error_classes import (
    DimensionValueMappingError,
    InvalidManifestException,
    MetricFlowInternalError,
    UnableToSatisfyQueryError,
)
from metricflow_semantics.filters.time_constraint import TimeRangeConstraint
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.model.semantics.simple_metric_input import SimpleMetricInput
from metricflow_semantics.naming.linkable_spec_name import StructuredLinkableSpecName
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_location import WhereFilterLocation
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_spec_lookup import (
    FilterSpecResolutionLookUp,
)
from metricflow_semantics.specs.bound_query_spec import BoundKeySource, BoundMetricSpec
from metricflow_semantics.specs.column_assoc import ColumnAssociationResolver
from metricflow_semantics.specs.constant_property_spec import ConstantPropertySpec
from metricflow_semantics.specs.entity_spec import EntitySpec
from metricflow_semantics.specs.instance_spec import InstanceSpec, LinkableInstanceSpec
from metricflow_semantics.specs.linkable_spec_set import LinkableSpecSet
from metricflow_semantics.specs.metadata_spec import MetadataSpec
from metricflow_semantics.specs.metric_spec import MetricSpec
from metricflow_semantics.specs.non_additive_dimension_spec import NonAdditiveDimensionSpec
from metricflow_semantics.specs.order_by_spec import OrderBySpec
from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec
from metricflow_semantics.specs.simple_metric_input_spec import (
    CumulativeDescription,
    JoinToTimeSpineDescription,
    SimpleMetricInputSpec,
    SimpleMetricRecipe,
)
from metricflow_semantics.specs.spec_set import InstanceSpecSet, group_specs_by_type
from metricflow_semantics.specs.time_dimension_spec import TimeDimensionSpec
from metricflow_semantics.specs.time_window import TimeWindow
from metricflow_semantics.specs.where_filter.where_filter_spec import WhereFilterSpec
from metricflow_semantics.specs.where_filter.where_filter_spec_factory import WhereFilterSpecFactory
from metricflow_semantics.sql.sql_join_type import SqlJoinType
from metricflow_semantics.sql.sql_table import SqlTable
from metricflow_semantics.time.dateutil_adjuster import DateutilTimePeriodAdjuster
from metricflow_semantics.time.granularity import ExpandedTimeGranularity
from metricflow_semantics.time.time_spine_source import TimeSpineSource
from metricflow_semantics.toolkit.cache.result_cache import ResultCache
from metricflow_semantics.toolkit.collections.ordered_set import FrozenOrderedSet, OrderedSet
from metricflow_semantics.toolkit.mf_graph.path_finding.pathfinder import MetricFlowPathfinder
from metricflow_semantics.toolkit.mf_graph.path_finding.weight_function import EdgeCountWeightFunction
from metricflow_semantics.toolkit.mf_logging.lazy_formattable import LazyFormat
from metricflow_semantics.toolkit.mf_logging.pretty_print import mf_pformat
from metricflow_semantics.toolkit.performance_helpers import ExecutionTimer, mf_log_duration
from metricflow_semantics.toolkit.string_helpers import mf_indent
from typing_extensions import override

from metricflow.dataflow.builder.aggregation_helper import NullFillValueMapping
from metricflow.dataflow.builder.builder_cache import (
    BuildAnyMetricOutputNodeInput,
    DataflowPlanBuilderCache,
    DataflowPlanOptionSet,
    FindSourceNodeRecipeInput,
    FindSourceNodeRecipeResult,
    MetricQueryDescriptor,
)
from metricflow.dataflow.builder.node_evaluator import (
    LinkableInstanceSatisfiabilityEvaluation,
    NodeEvaluatorForLinkableInstances,
)
from metricflow.dataflow.builder.simple_metric_input_spec_properties import SimpleMetricInputSpecProperties
from metricflow.dataflow.builder.source_node import SourceNodeBuilder, SourceNodeSet
from metricflow.dataflow.builder.source_node_recipe import SourceNodeRecipe
from metricflow.dataflow.dataflow_plan import (
    DataflowPlan,
    DataflowPlanNode,
)
from metricflow.dataflow.nodes.add_generated_uuid import AddGeneratedUuidColumnNode
from metricflow.dataflow.nodes.aggregate_simple_metric_inputs import AggregateSimpleMetricInputsNode
from metricflow.dataflow.nodes.alias_specs import AliasSpecsNode, SpecToAlias
from metricflow.dataflow.nodes.apply_dimension_value_mappings import (
    ApplyDimensionValueMappingsNode,
    DimensionValueMappingBinding,
)
from metricflow.dataflow.nodes.combine_aggregated_outputs import CombineAggregatedOutputsNode
from metricflow.dataflow.nodes.combine_bound_output import BoundParentBinding, CombineBoundOutputNode
from metricflow.dataflow.nodes.compute_metrics import ComputeMetricsNode
from metricflow.dataflow.nodes.constrain_time import ConstrainTimeRangeNode
from metricflow.dataflow.nodes.filter_elements import SelectorNode
from metricflow.dataflow.nodes.join_conversion_events import JoinConversionEventsNode
from metricflow.dataflow.nodes.join_over_time import JoinOverTimeRangeNode
from metricflow.dataflow.nodes.join_to_base import JoinDescription, JoinOnEntitiesNode
from metricflow.dataflow.nodes.join_to_custom_granularity import JoinToCustomGranularityNode
from metricflow.dataflow.nodes.join_to_time_spine import JoinToTimeSpineNode
from metricflow.dataflow.nodes.metric_time_transform import MetricTimeDimensionTransformNode
from metricflow.dataflow.nodes.min_max import MinMaxNode
from metricflow.dataflow.nodes.offset_base_grain_by_custom_grain import OffsetBaseGrainByCustomGrainNode
from metricflow.dataflow.nodes.offset_custom_granularity import OffsetCustomGranularityNode
from metricflow.dataflow.nodes.order_by_limit import OrderByLimitNode
from metricflow.dataflow.nodes.read_sql_source import ReadSqlSourceNode
from metricflow.dataflow.nodes.semi_additive_join import SemiAdditiveJoinNode
from metricflow.dataflow.nodes.where_filter import WhereFilterNode
from metricflow.dataflow.nodes.window_reaggregation_node import WindowReaggregationNode
from metricflow.dataflow.nodes.write_to_data_table import WriteToResultDataTableNode
from metricflow.dataflow.nodes.write_to_table import WriteToResultTableNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import (
    DataflowPlanOptimization,
    DataflowPlanOptimizerFactory,
)
from metricflow.dataset.dataset_classes import DataSet
from metricflow.metric_evaluation.dfs_me_planner import DepthFirstSearchMetricEvaluationPlanner
from metricflow.metric_evaluation.me_plan_table_formatter import MetricEvaluationPlanTableFormatter
from metricflow.metric_evaluation.metric_query_helper import MetricQueryHelper
from metricflow.metric_evaluation.metric_query_planner import MetricEvaluationPlanner
from metricflow.metric_evaluation.passthrough.passthrough_me_planner import PassThroughMetricEvaluationPlanner
from metricflow.metric_evaluation.plan.me_edges import MetricQueryDependencyEdge
from metricflow.metric_evaluation.plan.me_labels import TopLevelQueryLabel
from metricflow.metric_evaluation.plan.me_nodes import (
    ConversionMetricQueryNode,
    CumulativeMetricQueryNode,
    DerivedMetricsQueryNode,
    MetricQueryNode,
    MetricQueryNodeVisitor,
    SimpleMetricsQueryNode,
    TopLevelQueryNode,
)
from metricflow.metric_evaluation.plan.me_path import MutableMetricEvaluationPath
from metricflow.metric_evaluation.plan.me_plan import (
    MetricEvaluationPlan,
)
from metricflow.plan_conversion.node_processor import (
    PredicateInputType,
    PredicatePushdownState,
    PreJoinNodeProcessor,
)
from metricflow.plan_conversion.to_sql_plan.dataflow_to_subquery import DataflowNodeToSqlSubqueryVisitor
from metricflow_semantic_interfaces.protocols.metric import (
    ConstantPropertyInput,
    ConversionTypeParams,
    MetricType,
)
from metricflow_semantic_interfaces.references import MetricReference, TimeDimensionReference
from metricflow_semantic_interfaces.type_enums.time_granularity import TimeGranularity
from metricflow_semantic_interfaces.validations.unique_valid_name import MetricFlowReservedKeywords

logger = logging.getLogger(__name__)


class DataflowPlanBuilder:
    """Builds a dataflow plan to satisfy a given query.

    按 QuerySpec 展开指标依赖、选源与关联维度，最后生成可供 SQL 转换的操作图。
    """

    def __init__(  # noqa: D107
        self,
        source_node_set: SourceNodeSet,
        semantic_manifest_lookup: SemanticManifestLookup,
        node_output_resolver: DataflowNodeToSqlSubqueryVisitor,
        column_association_resolver: ColumnAssociationResolver,
        source_node_builder: SourceNodeBuilder,
        dataflow_plan_builder_cache: Optional[DataflowPlanBuilderCache] = None,
    ) -> None:
        # 选源与实体路径评估需要语义模型之间的关系，不能只看物理表名。
        self._semantic_model_lookup = semantic_manifest_lookup.semantic_model_lookup
        self._value_mapping_lookup = semantic_manifest_lookup.value_mapping_lookup
        # 将 MetricSpec 指向的名称解析为指标定义，确定类型、依赖和聚合时间规则。
        self._metric_lookup = semantic_manifest_lookup.metric_lookup
        # 将简单指标名映射到具体输入表达式/聚合规则，生成 SimpleMetricRecipe。
        self._manifest_object_lookup = semantic_manifest_lookup.manifest_object_lookup

        # 逻辑 metric_time 的统一引用；把不同源的聚合时间列映射到用户可查询的同一时间维度。
        self._metric_time_dimension_reference = DataSet.metric_time_dimension_reference()
        # 已建好的可选来源。选源器从中挑能提供指标输入的左侧节点和补维度的右侧节点。
        self._source_node_set = source_node_set
        # 保证 Builder 创建的语义 Spec 与后续 SQL Visitor 使用同一列命名约定。
        self._column_association_resolver = column_association_resolver
        # 预览候选数据流节点的输出 InstanceSet，判断其能否提供需要的指标输入、维度和 JOIN 键。
        self._node_data_set_resolver = node_output_resolver
        # 查询把指标作为分组来源时，为这种特殊来源构建额外源节点。
        self._source_node_builder = source_node_builder
        # 为累计窗口、时间偏移扩展源读取范围；避免只读用户输出窗口而少算历史数据。
        self._time_period_adjuster = DateutilTimePeriodAdjuster()
        # 复用成本高的源/JOIN 规划和指标分支；键包含粒度、过滤与优化上下文。
        self._cache = dataflow_plan_builder_cache or DataflowPlanBuilderCache()
        # 供日志/调试展示指标依赖图的格式化器。
        self._metric_evaluation_plan_formatter = MetricEvaluationPlanTableFormatter()
        # 集中处理指标定义中的查询规则，供各指标类型构建分支时复用。
        self._query_helper = MetricQueryHelper(metric_lookup=semantic_manifest_lookup.metric_lookup)

    def build_plan(
        self,
        query_spec: MetricFlowQuerySpec,
        output_sql_table: Optional[SqlTable] = None,
        output_selection_specs: Optional[InstanceSpecSet] = None,
        optimizations: FrozenSet[DataflowPlanOptimization] = frozenset(),
        me_plan_override: Optional[MetricEvaluationPlan] = None,
    ) -> DataflowPlan:
        """Generate a plan for reading the results of a query with the given spec into a data_table or table."""
        # 此入口构建普通指标查询；“把指标作为分组项”的来源查询才需要特殊的指标实例输出模式。
        option_set = DataflowPlanOptionSet(
            optimizations=frozenset(optimizations),
            output_group_by_metric_instances=False,
        )
        metrics_output_node = self._build_query_output_node(
            query_spec=query_spec,
            option_set=option_set,
            me_plan_override=me_plan_override,
        )

        if output_selection_specs is not None:
            metrics_output_node = SelectorNode.create(
                parent_node=metrics_output_node, include_specs=output_selection_specs
            )

        output_group_by_item_specs: tuple[InstanceSpec, ...] = (
            *query_spec.dimension_specs,
            *query_spec.time_dimension_specs,
            *query_spec.entity_specs,
        )
        if query_spec.bound_query_spec is not None:
            output_group_by_item_specs = query_spec.bound_query_spec.output_keys

        # 指标分支完成后再追加排序、限行、别名和输出节点，避免提前截断某个指标的计算输入。
        sink_node = DataflowPlanBuilder.build_sink_node(
            parent_node=metrics_output_node,
            value_mapping_bindings=self._bind_value_mappings(metrics_output_node, query_spec),
            desired_output_metric_specs=query_spec.metric_specs,
            desired_output_group_by_item_specs=output_group_by_item_specs,
            order_by_specs=query_spec.order_by_specs,
            output_sql_table=output_sql_table,
            limit=query_spec.limit,
        )

        plan_id = DagId.from_id_prefix(StaticIdPrefix.DATAFLOW_PLAN_PREFIX)
        # sink 通过 parent_nodes 引用完整上游 DAG；组装计划不执行数据库查询。
        plan = DataflowPlan(sink_nodes=[sink_node], plan_id=plan_id)
        # SOURCE_SCAN 等优化可能把多个指标分支合为一次源扫描。
        optimized_plan = self._optimize_plan(plan=plan, option_set=option_set)
        logger.debug(LazyFormat("Generated final plan", optimized_plan=lambda: optimized_plan.structure_text()))
        return optimized_plan

    def _build_bound_query_output_node(
        self,
        query_spec: MetricFlowQuerySpec,
        option_set: DataflowPlanOptionSet,
    ) -> DataflowPlanNode:
        """Compute each native root before aligning its results on public output keys."""
        bound_query_spec = query_spec.bound_query_spec
        assert bound_query_spec is not None
        simple_metric_node_cache: ResultCache[BuildAnyMetricOutputNodeInput, DataflowPlanNode] = ResultCache()
        binding_groups: dict[tuple[BoundKeySource, ...], list[BoundMetricSpec]] = {}
        for metric_binding in bound_query_spec.metric_bindings:
            # Native roots compute unaliased source specs; aliases only name final outputs.
            key_sources = tuple(
                BoundKeySource(key_source.output_key, key_source.source_spec.with_alias(None))
                for key_source in metric_binding.key_sources
            )
            binding_groups.setdefault(key_sources, []).append(metric_binding)

        parent_nodes: list[DataflowPlanNode] = []
        parent_bindings: list[BoundParentBinding] = []
        for key_sources, metric_bindings in binding_groups.items():
            branches = tuple(
                self._build_query_output_node(
                    query_spec=binding.source_query_spec,
                    option_set=option_set,
                    simple_metric_node_cache=simple_metric_node_cache,
                )
                for binding in metric_bindings
            )
            # Equal source-key mappings have the same grouping grain. The native combine
            # optimizer still decides whether their filters / calculations allow scan fusion.
            parent_node = branches[0] if len(branches) == 1 else CombineAggregatedOutputsNode.create(branches)
            output_metric_specs = tuple(binding.metric_spec.with_alias(None) for binding in metric_bindings)
            if query_spec.filter_intersection.where_filters:
                # Root calculations retain query filters in their metric identity. Normalize
                # only the completed outputs, as ordinary output aliasing does, before binding.
                parent_node = AliasSpecsNode.create(
                    parent_node, tuple(SpecToAlias(spec, spec) for spec in output_metric_specs)
                )
            parent_nodes.append(parent_node)
            parent_bindings.append(BoundParentBinding(key_sources, output_metric_specs))
        return CombineBoundOutputNode.create(parent_nodes, bound_query_spec.output_keys, tuple(parent_bindings))

    def _build_query_output_node(
        self,
        query_spec: MetricFlowQuerySpec,
        option_set: DataflowPlanOptionSet,
        me_plan_override: Optional[MetricEvaluationPlan] = None,
        simple_metric_node_cache: Optional[ResultCache[BuildAnyMetricOutputNodeInput, DataflowPlanNode]] = None,
    ) -> DataflowPlanNode:
        """Build SQL output node from query inputs. May be used to build query DFP or source node.

        If `me_plan_override` is provided, it's used instead of generating one (for testing).
        """
        if query_spec.bound_query_spec is not None:
            assert me_plan_override is None, "A bound query uses one native evaluation plan per root"
            return self._build_bound_query_output_node(query_spec, option_set)

        for metric_spec in query_spec.metric_specs:
            if (
                len(metric_spec.where_filter_specs) > 0
                or metric_spec.offset_to_grain is not None
                or metric_spec.offset_window is not None
            ):
                raise ValueError(
                    f"The metric specs in the query spec should not contain any metric modifiers. Got: {metric_spec}"
                )

        filter_spec_factory = WhereFilterSpecFactory(
            column_association_resolver=self._column_association_resolver,
            spec_resolution_lookup=query_spec.filter_spec_resolution_lookup,
            custom_grain_names=self._semantic_model_lookup.custom_granularity_names,
        )

        # 按本次查询的指标集合确定筛选作用域，将请求中的交集条件解析为过滤规格；
        # 作用域用于查找筛选项的解析结果，不代表这些条件已经在数据源执行。
        query_level_filter_specs = tuple(
            filter_spec_factory.create_from_where_filter_intersection(
                filter_location=WhereFilterLocation.for_query(
                    tuple(metric_spec.reference for metric_spec in query_spec.metric_specs)
                ),
                filter_intersection=query_spec.filter_intersection,
            )
        )

        # 初始状态只允许时间范围下推；普通 WHERE 条件仍放在下面的指标规格中，
        # 并未放进此状态或启用维度条件下推，具体应用位置留给后续数据流构建。
        predicate_pushdown_state = PredicatePushdownState.create(
            time_range_constraint=query_spec.time_range_constraint,
            where_filter_specs=(),
            pushdown_enabled_types=frozenset({PredicateInputType.TIME_RANGE_CONSTRAINT}),
        )

        # 为每个请求指标创建附带查询级筛选的 MetricSpec，不修改原始 QuerySpec；
        # 此时还没有展开指标定义中的输入依赖、定义级筛选或输入级筛选。
        metric_specs = tuple(
            MetricSpec.create(
                element_name=metric_spec.element_name,
                where_filter_specs=query_level_filter_specs,
            )
            for metric_spec in query_spec.metric_specs
        )

        # 用去除输出别名的维度、时间维度和实体规格确定计算粒度，避免别名干扰分组复用。
        group_by_item_specs_without_aliases = query_spec.linkable_specs.without_aliases

        if me_plan_override is None:
            me_planner: MetricEvaluationPlanner
            # 默认 DFS 每次创建单指标节点；PassThrough 规划器还可将同源且查询属性兼容的简单指标分组。
            if DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION in option_set.optimizations:
                me_planner = PassThroughMetricEvaluationPlanner(
                    manifest_object_lookup=self._manifest_object_lookup,
                    metric_lookup=self._metric_lookup,
                    column_association_resolver=self._column_association_resolver,
                )
            else:
                me_planner = DepthFirstSearchMetricEvaluationPlanner(
                    manifest_object_lookup=self._manifest_object_lookup,
                    metric_lookup=self._metric_lookup,
                    column_association_resolver=self._column_association_resolver,
                )

            # 交给所选规划器的是指标规格、分组粒度、下推状态及按作用域解析筛选的工厂。
            # DFS 分支会展开 ratio/derived 的直接依赖；返回的仍是指标依赖图，尚非数据流或 SQL。
            me_plan_override = me_planner.build_plan(
                metric_specs=metric_specs,
                group_by_item_specs=group_by_item_specs_without_aliases.as_tuple,
                predicate_pushdown_state=predicate_pushdown_state,
                filter_spec_factory=filter_spec_factory,
            )
            logger.debug(
                LazyFormat(
                    "Generated metric evaluation plan",
                    planner_class=me_planner.__class__.__name__,
                    me_plan=lambda: self._metric_evaluation_plan_formatter.format_plan(me_plan_override),
                )
            )
        else:
            logger.debug(
                LazyFormat(
                    "Using provided metric evaluation plan",
                    me_plan=lambda: self._metric_evaluation_plan_formatter.format_plan(me_plan_override),
                )
            )
        # To convert the metric evaluation plan to a dataflow plan, visit the nodes in the metric evaluation plan in
        # DFS order i.e. for a given evaluation plan node A, convert the sources of A to the corresponding dataflow,
        # then use those converted nodes as inputs to build the dataflow that corresponds to A.
        top_level_query_node = me_plan_override.node_with_label(TopLevelQueryLabel.get_instance())
        # On visit, the metric evaluation plan node is mapped to a dataflow branch and stored here.
        # 键是指标查询节点，值是该节点已转换出的数据流分支；避免重复转换依赖节点。
        query_node_to_dataflow_node: dict[MetricQueryNode, DataflowPlanNode] = {}

        # Handling of `output_group_by_metric_instances` is currently odd because the flag only applies to the direct
        # source nodes of the query node. This needs to be simplified by changing how
        # `output_group_by_metric_instances` is implemented to use a dedicated dataflow node.
        nodes_to_output_group_by_metric_instances: set[MetricQueryNode] = set()
        # 此选项只传给顶层的直接依赖，不表示是否输出普通 GROUP BY 维度。
        if option_set.output_group_by_metric_instances:
            nodes_to_output_group_by_metric_instances.update(me_plan_override.successors(top_level_query_node))

        # 与按求值节点去重的字典不同，这个缓存按单指标构建上下文复用数据流分支。
        if simple_metric_node_cache is None:
            simple_metric_node_cache = ResultCache()
        # Instead of the pathfinder, this could also be handled using a recursive function, but having the path can
        # aid debugging.
        pathfinder: MetricFlowPathfinder[
            MetricQueryNode, MetricQueryDependencyEdge, MutableMetricEvaluationPath
        ] = MetricFlowPathfinder()
        weight_function: EdgeCountWeightFunction[
            MetricQueryNode, MetricQueryDependencyEdge, MutableMetricEvaluationPath
        ] = EdgeCountWeightFunction()

        # 初始路径只有顶层节点；遍历沿“使用者 -> 指标依赖”的边追加路径，返回时原地回退。
        mutable_path = MutableMetricEvaluationPath.create(top_level_query_node)
        # target_nodes=None 时先 yield 依赖路径，再 yield 当前路径，保证转换节点时输入分支已准备好。
        # 共享依赖仍可能通过多条路径被访问；下方字典仅跳过重复转换，不剪掉 DFS 的重复探索。
        for path in pathfinder.find_paths_dfs(
            graph=me_plan_override,
            initial_path=mutable_path,
            target_nodes=None,
            weight_function=weight_function,
            max_path_weight=MetricEvaluationPlan.MAX_METRIC_DEFINITION_RECURSION_DEPTH,
        ):
            if len(path.nodes) == 0:
                raise MetricFlowInternalError(
                    LazyFormat("DFS traversal should have yielded non-empty paths", path=path)
                )
            # DFS 当前处理的指标查询节点；其依赖会先被转换。
            current_query_node = path.nodes[-1]
            # 已转换的节点跳过本轮循环；不是退出整个方法，也不会删除已构建的数据流分支。
            if current_query_node in query_node_to_dataflow_node:
                continue

            # 当前节点的依赖对应的数据流分支，作为 Visitor 构建此节点时的输入。
            input_dataflow_plan_nodes: list[DataflowPlanNode] = []
            for source_query_node in me_plan_override.source_nodes(current_query_node):
                input_dataflow_plan_node = query_node_to_dataflow_node.get(source_query_node)
                if input_dataflow_plan_node is None:
                    raise MetricFlowInternalError(
                        LazyFormat(
                            "A dataflow node has not been generated for given metric evaluation node. This indicates an"
                            " error in traversal.",
                            source_query_node=source_query_node,
                            valid_nodes=query_node_to_dataflow_node.keys(),
                        )
                    )
                input_dataflow_plan_nodes.append(input_dataflow_plan_node)

            # 根据节点类型分派到对应 visit_* 方法，生成这个节点的数据流分支。
            dataflow_plan_node = current_query_node.accept(
                DataflowPlanBuilder._EvaluationNodeToDataflowNodeConverter(
                    dataflow_plan_builder=self,
                    filter_spec_factory=filter_spec_factory,
                    input_dataflow_plan_nodes=input_dataflow_plan_nodes,
                    option_set=option_set.with_output_group_by_metric_instances(
                        current_query_node in nodes_to_output_group_by_metric_instances
                    ),
                    simple_metric_node_cache=simple_metric_node_cache,
                )
            )
            # 保存的是分支末端节点；其 parent_nodes 递归连接读取、JOIN、过滤等上游操作。
            query_node_to_dataflow_node[current_query_node] = dataflow_plan_node

        output_node = query_node_to_dataflow_node.get(top_level_query_node)

        if output_node is None:
            raise RuntimeError(
                LazyFormat(
                    "A dataflow plan node was not created for the top level query node."
                    " This indicates an error in graph traversal.",
                    top_level_query_node=top_level_query_node,
                    mapped_query_nodes=list(query_node_to_dataflow_node),
                )
            )

        return output_node

    def _optimize_plan(self, plan: DataflowPlan, option_set: DataflowPlanOptionSet) -> DataflowPlan:
        # 此处重写数据流 DAG，与后续 SQL 的 O0~O5 优化不同；输入分支数不必等于请求指标数。
        optimizer_factory = DataflowPlanOptimizerFactory(self._node_data_set_resolver)
        for optimizer in optimizer_factory.get_optimizers(option_set.optimizations):
            logger.debug(LazyFormat(lambda: f"Applying optimizer: {optimizer.__class__.__name__}"))
            try:
                plan = optimizer.optimize(plan)
                logger.debug(
                    LazyFormat(
                        lambda: f"After applying optimizer {optimizer.__class__.__name__}, the dataflow plan is:\n"
                        f"{mf_indent(plan.structure_text())}"
                    )
                )
            except Exception:
                logger.exception(f"Got an exception applying {optimizer.__class__.__name__}")

        return plan

    def _get_minimum_metric_time_spec_for_metric(self, metric_reference: MetricReference) -> TimeDimensionSpec:
        """Gets the minimum metric time spec for the given metric reference."""
        min_granularity = ExpandedTimeGranularity.from_time_granularity(
            self._metric_lookup.get_min_queryable_time_granularity(metric_reference)
        )
        return DataSet.metric_time_dimension_spec(min_granularity)

    def _build_aggregated_conversion_node(
        self,
        metric_spec: MetricSpec,
        base_simple_metric_recipe: SimpleMetricRecipe,
        conversion_simple_metric_recipe: SimpleMetricRecipe,
        option_set: DataflowPlanOptionSet,
        entity_spec: EntitySpec,
        window: Optional[TimeWindow],
        queried_linkable_specs: LinkableSpecSet,
        predicate_pushdown_state: PredicatePushdownState,
        constant_properties: Optional[Sequence[ConstantPropertyInput]] = None,
    ) -> DataflowPlanNode:
        """Builds a node that contains aggregated values of conversions and opportunities."""
        # Pushdown parameters vary with conversion metrics due to the way the time joins are applied.
        # Due to other outstanding issues with conversion metric filters, we disable predicate
        # pushdown for any filter parameter set that is not part of the original time range constraint
        # implementation.
        disabled_pushdown_state = PredicatePushdownState.with_pushdown_disabled()
        time_range_only_pushdown_state = PredicatePushdownState.create(
            time_range_constraint=predicate_pushdown_state.time_range_constraint,
            where_filter_specs=tuple(),
            pushdown_enabled_types=frozenset([PredicateInputType.TIME_RANGE_CONSTRAINT]),
        )

        # Build simple-metric recipes
        base_required_linkable_specs = self.__get_required_linkable_specs(
            queried_linkable_specs=queried_linkable_specs,
            filter_specs=base_simple_metric_recipe.combined_filter_specs,
        )
        base_spec = SimpleMetricInputSpec(
            element_name=base_simple_metric_recipe.simple_metric_input.name,
        )

        base_source_node_recipe = self._find_source_node_recipe(
            FindSourceNodeRecipeInput(
                simple_metric_input_specs=(
                    SimpleMetricInputSpec(
                        element_name=base_simple_metric_recipe.simple_metric_input.name,
                    ),
                ),
                predicate_pushdown_state=time_range_only_pushdown_state,
                linkable_spec_set=base_required_linkable_specs,
                optimizations=option_set.optimizations,
            )
        )
        logger.debug(
            LazyFormat("Got recipe for base input metric aggregation", base_source_node_recipe=base_source_node_recipe)
        )
        conversion_spec = SimpleMetricInputSpec(
            element_name=conversion_simple_metric_recipe.simple_metric_input.name,
        )
        conversion_source_node_recipe = self._find_source_node_recipe(
            FindSourceNodeRecipeInput(
                simple_metric_input_specs=(
                    SimpleMetricInputSpec(
                        element_name=conversion_simple_metric_recipe.simple_metric_input.name,
                    ),
                ),
                predicate_pushdown_state=disabled_pushdown_state,
                linkable_spec_set=LinkableSpecSet(),
                optimizations=option_set.optimizations,
            )
        )
        logger.debug(
            LazyFormat(
                lambda: f"Recipe for input conversion metric aggregation:\n{mf_pformat(conversion_source_node_recipe)}"
            )
        )
        if base_source_node_recipe is None:
            raise UnableToSatisfyQueryError(
                f"Unable to join all items in request. Measure: {base_simple_metric_recipe}; Specs to join: {base_required_linkable_specs}"
            )
        if conversion_source_node_recipe is None:
            raise UnableToSatisfyQueryError(
                f"Unable to build dataflow plan for input conversion metric: {conversion_simple_metric_recipe}"
            )

        # Gets the aggregated opportunities
        aggregated_base_metric_input_node = self.build_aggregated_simple_metric_input(
            simple_metric_recipe=base_simple_metric_recipe,
            predicate_pushdown_state=predicate_pushdown_state,
            option_set=option_set,
        )

        # Build unaggregated conversions source node
        # Generate UUID column for conversion source to uniquely identify each row
        unaggregated_conversion_input_metric_node = AddGeneratedUuidColumnNode.create(
            parent_node=conversion_source_node_recipe.source_node
        )

        # Get the time dimension used to calculate the conversion window
        # Currently, both the base/conversion input metrics uses metric_time as it's the default agg time dimension.
        # However, eventually, there can be user-specified time dimensions used for this calculation.
        min_metric_time_spec = self._get_minimum_metric_time_spec_for_metric(metric_spec.reference)

        # Filter the source nodes with only the required specs needed for the calculation
        constant_property_specs = []
        required_local_specs = [base_spec, entity_spec, min_metric_time_spec] + list(
            base_source_node_recipe.required_local_linkable_specs.as_tuple
        )
        for constant_property in constant_properties or []:
            base_property_spec = self._semantic_model_lookup.get_element_spec_for_name(constant_property.base_property)
            conversion_property_spec = self._semantic_model_lookup.get_element_spec_for_name(
                constant_property.conversion_property
            )
            required_local_specs.append(base_property_spec)
            constant_property_specs.append(
                ConstantPropertySpec(base_spec=base_property_spec, conversion_spec=conversion_property_spec)
            )

        # Build the unaggregated base input metric node for computing conversions
        unaggregated_base_input_metric_node = self._build_pre_aggregation_plan(
            source_node=base_source_node_recipe.source_node,
            join_targets=base_source_node_recipe.join_targets,
            specs_to_keep_for_aggregation=group_specs_by_type(required_local_specs)
            .merge(base_required_linkable_specs.as_instance_spec_set)
            .dedupe(),
            custom_granularity_specs=base_required_linkable_specs.time_dimension_specs_with_custom_grain,
            where_filter_specs=base_simple_metric_recipe.combined_filter_specs,
        )

        # Gets the successful conversions using JoinConversionEventsNode
        # The conversion events are joined by the base events which are already time constrained. However, this could
        # be still be constrained, where we adjust the time range to the window size similar to cumulative, but
        # adjusted in the opposite direction.
        join_conversion_node = JoinConversionEventsNode.create(
            base_node=unaggregated_base_input_metric_node,
            base_time_dimension_spec=min_metric_time_spec,
            conversion_node=unaggregated_conversion_input_metric_node,
            conversion_simple_metric_input_spec=conversion_spec,
            conversion_time_dimension_spec=min_metric_time_spec,
            unique_identifier_keys=(MetadataSpec(MetricFlowReservedKeywords.MF_INTERNAL_UUID.value),),
            entity_spec=entity_spec,
            window=window,
            constant_properties=constant_property_specs,
        )

        # Aggregate the conversion events with the JoinConversionEventsNode as the source node.
        recipe_with_join_conversion_source_node = SourceNodeRecipe(
            source_node=join_conversion_node,
            required_local_linkable_specs=queried_linkable_specs,
            join_linkable_instances_recipes=(),
            all_linkable_specs_required_for_source_nodes=queried_linkable_specs,
        )
        # TODO: Refine conversion metric configuration to fit into the standard dataflow plan building model
        # In this case we override the simple-metric input recipe, which currently results in us bypassing
        # predicate pushdown rather than relying on happenstance in the way the code is laid out we also
        # explicitly disable predicate pushdown until we are ready to fully support it for conversion metrics.
        aggregated_conversions_node = self.build_aggregated_simple_metric_input(
            simple_metric_recipe=conversion_simple_metric_recipe,
            predicate_pushdown_state=disabled_pushdown_state,
            option_set=option_set,
            source_node_recipe=recipe_with_join_conversion_source_node,
        )

        # Combine the aggregated opportunities and conversion data sets
        return CombineAggregatedOutputsNode.create(
            parent_nodes=(aggregated_base_metric_input_node, aggregated_conversions_node)
        )

    def _build_conversion_metric_output_node(
        self,
        metric_spec: MetricSpec,
        queried_linkable_specs: LinkableSpecSet,
        filter_spec_factory: WhereFilterSpecFactory,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
    ) -> ComputeMetricsNode:
        """Builds a compute metric node for a conversion metric."""
        metric_reference = metric_spec.reference
        metric = self._metric_lookup.get_metric(metric_reference)
        conversion_type_params = metric.type_params.conversion_type_params
        assert conversion_type_params, "A conversion metric should have type_params.conversion_type_params defined."

        # This is the filter that's defined for the conversion metric in the configs.
        metric_definition_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
            filter_location=WhereFilterLocation.for_metric(metric_spec.reference),
            filter_intersection=metric.filter,
        )
        conversion_metric_filter_specs = tuple(metric_definition_filter_specs) + metric_spec.where_filter_specs

        base_metric_recipe, conversion_metric_recipe = self._build_input_recipes_for_conversion_metric(
            metric_reference=metric_spec.reference,
            conversion_type_params=conversion_type_params,
            filter_spec_factory=filter_spec_factory,
            descendant_filter_specs=conversion_metric_filter_specs,
            queried_linkable_specs=queried_linkable_specs,
        )
        # TODO: [custom granularity] change this to an assertion once we're sure there aren't exceptions
        if not StructuredLinkableSpecName.from_name(
            qualified_name=conversion_type_params.entity, custom_granularity_names=()
        ).is_element_name:
            logger.warning(
                LazyFormat(
                    lambda: f"Found additional annotations in type param entity name `{conversion_type_params.entity}`, which "
                    "should be a simple element name reference. This should have been blocked by model validation!"
                )
            )
        entity_spec = EntitySpec(element_name=conversion_type_params.entity, entity_links=())
        logger.debug(
            LazyFormat(
                "Building aggregated conversion node",
                metric_spec=metric_spec,
                base_metric_recipe=base_metric_recipe,
                conversion_metric_recipe=conversion_metric_recipe,
                entity_spec=entity_spec,
            )
        )

        aggregated_conversion_node = self._build_aggregated_conversion_node(
            metric_spec=metric_spec,
            base_simple_metric_recipe=base_metric_recipe,
            conversion_simple_metric_recipe=conversion_metric_recipe,
            option_set=option_set,
            queried_linkable_specs=queried_linkable_specs,
            predicate_pushdown_state=predicate_pushdown_state,
            entity_spec=entity_spec,
            window=TimeWindow.create_from_dsi_time_window(conversion_type_params.window)
            if conversion_type_params.window is not None
            else None,
            constant_properties=conversion_type_params.constant_properties,
        )

        return self.build_computed_metrics_node(
            metric_spec=metric_spec,
            aggregated_node=aggregated_conversion_node,
            option_set=option_set,
            aggregated_to_elements=set(queried_linkable_specs.as_tuple),
        )

    def _build_cumulative_metric_output_node(
        self,
        metric_spec: MetricSpec,
        queried_linkable_specs: LinkableSpecSet,
        filter_spec_factory: WhereFilterSpecFactory,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
    ) -> DataflowPlanNode:
        metric_reference = metric_spec.reference
        metric = self._metric_lookup.get_metric(metric_reference)
        if metric.type is not MetricType.CUMULATIVE:
            raise RuntimeError(
                LazyFormat("This method should have been called with a cumulative metric", metric=metric)
            )
        min_metric_time_spec = self._get_minimum_metric_time_spec_for_metric(metric_spec.reference)
        min_granularity = min_metric_time_spec.time_granularity

        queried_agg_time_dimension_specs = FrozenOrderedSet(queried_linkable_specs.time_dimension_specs).intersection(
            self._metric_lookup.get_aggregation_time_dimension_specs(
                metric_reference=metric_spec.reference,
            )
        )

        query_includes_agg_time_dimension_with_min_granularity = False
        for time_dimension_spec in queried_agg_time_dimension_specs:
            if time_dimension_spec.time_granularity == min_granularity:
                query_includes_agg_time_dimension_with_min_granularity = True
                break

        # If a cumulative metric is queried without its minimum granularity, it will need to be aggregated twice:
        # once as a normal metric, and again using a window function to narrow down to one row per granularity period.
        # In this case, add metric time at the default granularity to the linkable specs. It will be used in the order by
        # clause of the window function and later excluded from the output selections.
        requires_window_reaggregation = not (
            query_includes_agg_time_dimension_with_min_granularity or len(queried_agg_time_dimension_specs) == 0
        )
        required_linkable_specs = queried_linkable_specs
        if requires_window_reaggregation:
            required_linkable_specs = queried_linkable_specs.add_specs(time_dimension_specs=(min_metric_time_spec,))

        cumulative_grain_to_date: Optional[TimeGranularity] = None
        if (
            metric.type_params.cumulative_type_params
            and metric.type_params.cumulative_type_params.grain_to_date is not None
        ):
            cumulative_grain_to_date = error_if_not_standard_grain(
                context=f"CumulativeMetric({metric_spec.element_name}).grain_to_date",
                input_granularity=metric.type_params.cumulative_type_params.grain_to_date,
            )

        cumulative_type_params = metric.type_params.cumulative_type_params
        if cumulative_type_params is None:
            raise InvalidManifestException(
                LazyFormat(
                    "`cumulative_type_params` should be set for cumulative metrics",
                    metric=metric,
                )
            )
        cumulative_metric_input = cumulative_type_params.metric
        if cumulative_metric_input is None:
            raise InvalidManifestException(
                LazyFormat(
                    "`metric` should be set for cumulative metrics",
                    metric=metric,
                )
            )

        # This is the filter that's defined for the cumulative metric in the configs.
        metric_definition_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
            filter_location=WhereFilterLocation.for_metric(metric_spec.reference),
            filter_intersection=metric.filter,
        )
        cumulative_metric_filter_spec_set = tuple(metric_definition_filter_specs) + metric_spec.where_filter_specs

        simple_metric_recipe = self._build_simple_metric_recipe(
            simple_metric_input=self._manifest_object_lookup.simple_metric_name_to_input[cumulative_metric_input.name],
            queried_linkable_specs=required_linkable_specs,
            child_metric_offset_window=metric_spec.offset_window,
            child_metric_offset_to_grain=metric_spec.offset_to_grain,
            cumulative_description=CumulativeDescription(
                cumulative_window=(
                    TimeWindow.create_from_dsi_time_window(metric.type_params.cumulative_type_params.window)
                    if metric.type_params.cumulative_type_params and metric.type_params.cumulative_type_params.window
                    else None
                ),
                cumulative_grain_to_date=cumulative_grain_to_date,
            ),
            additional_filter_specs=cumulative_metric_filter_spec_set,
            filter_spec_factory=filter_spec_factory,
        )
        aggregated_node = self.build_aggregated_simple_metric_input(
            simple_metric_recipe=simple_metric_recipe,
            predicate_pushdown_state=predicate_pushdown_state,
            option_set=option_set,
        )
        aggregated_to_elements = set(required_linkable_specs.as_tuple)

        # The simple metric is computed to handle `fill_nulls_with`.
        compute_simple_metric_node = self.build_computed_metrics_node(
            metric_spec=MetricSpec.create(element_name=cumulative_metric_input.name),
            aggregated_node=aggregated_node,
            aggregated_to_elements=aggregated_to_elements,
            # Due to the way that `DataflowNodeToSqlSubqueryVisitor` works, only the outermost
            # `ComputeMetricsNode` should be built with this set.
            option_set=option_set.with_output_group_by_metric_instances(False),
        )

        compute_metrics_node = self.build_computed_metrics_node(
            metric_spec=metric_spec,
            aggregated_node=compute_simple_metric_node,
            aggregated_to_elements=aggregated_to_elements,
            option_set=option_set,
        )

        if requires_window_reaggregation:
            return WindowReaggregationNode.create(
                parent_node=compute_metrics_node,
                metric_spec=metric_spec,
                order_by_spec=min_metric_time_spec,
                partition_by_specs=queried_linkable_specs.as_tuple,
            )

        return compute_metrics_node

    def _build_simple_metric_output_node(
        self,
        metric_spec: MetricSpec, # 引用了那个指标
        queried_linkable_specs: LinkableSpecSet,
        filter_spec_factory: WhereFilterSpecFactory,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
    ) -> DataflowPlanNode:
        """Builds a node to compute a metric that is not defined from other metrics.

        单个简单指标分支：MetricSpec -> SimpleMetricRecipe -> 聚合输入节点 -> ComputeMetricsNode。
        """
        # MetricSpec 是查询引用；Metric 是 manifest 中的完整定义。
        metric_reference = metric_spec.reference
        metric = self._metric_lookup.get_metric(metric_reference)
        if metric.type is not MetricType.SIMPLE:
            raise RuntimeError(LazyFormat("This method should have been called with a simple metric", metric=metric))

        # 从定义取出聚合函数、表达式和时间列，合并本次查询的分组与过滤要求。
        simple_metric_recipe = self._build_simple_metric_recipe(
            simple_metric_input=self._manifest_object_lookup.simple_metric_name_to_input[metric.name],
            queried_linkable_specs=queried_linkable_specs,
            child_metric_offset_window=metric_spec.offset_window,
            child_metric_offset_to_grain=metric_spec.offset_to_grain,
            cumulative_description=None,
            filter_spec_factory=filter_spec_factory,
            additional_filter_specs=metric_spec.where_filter_specs,
        )

        # 选择源节点、关联缺少的维度、应用过滤，然后按分组项聚合简单指标输入。
        aggregated_simple_metric_input_node = self.build_aggregated_simple_metric_input(
            simple_metric_recipe=simple_metric_recipe,
            predicate_pushdown_state=predicate_pushdown_state,
            option_set=option_set,
        )

        # 把聚合后的输入值转为最终 MetricSpec 对应的指标列。
        return self.build_computed_metrics_node(
            metric_spec=metric_spec,
            aggregated_node=aggregated_simple_metric_input_node,
            option_set=option_set,
            aggregated_to_elements=set(queried_linkable_specs.as_tuple),
        )

    def _build_derived_metric_output_node(
        self,
        metric_spec: MetricSpec,
        passthrough_metric_specs: OrderedSet[MetricSpec],
        queried_linkable_specs: LinkableSpecSet,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
        input_dataflow_plan_nodes: Sequence[DataflowPlanNode],
    ) -> DataflowPlanNode:
        logger.debug(LazyFormat("Building derived metric output node", metric_spec=metric_spec))

        # 依赖已由 DFS 转换完成。比率先组合分子、分母；仅依赖一个指标的表达式可直接使用其输出。
        input_node = (
            input_dataflow_plan_nodes[0]
            if len(input_dataflow_plan_nodes) == 1
            else CombineAggregatedOutputsNode.create(input_dataflow_plan_nodes)
        )
        # ComputeMetricsNode 声明指标表达式及透传项，具体 SQL 表达式由后续转换器生成。
        output_node: DataflowPlanNode = ComputeMetricsNode.create(
            parent_node=input_node,
            computed_metric_specs=[metric_spec],
            passthrough_metric_specs=tuple(passthrough_metric_specs),
            output_group_by_metric_instances=option_set.output_group_by_metric_instances,
            aggregated_to_elements=set(queried_linkable_specs.as_tuple),
        )

        # For ratio / derived metrics with time offset, apply offset join here. Constraints will be applied after the offset
        # to avoid filtering out values that will be changed.
        queried_agg_time_dimension_specs = FrozenOrderedSet(queried_linkable_specs.time_dimension_specs).intersection(
            self._metric_lookup.get_aggregation_time_dimension_specs(
                metric_reference=metric_spec.reference,
            )
        )

        if metric_spec.has_time_offset and queried_agg_time_dimension_specs:
            output_node = self._build_time_spine_join_node_for_nested_offset(
                queried_agg_time_dimension_specs=tuple(queried_agg_time_dimension_specs),
                queried_linkable_specs=queried_linkable_specs.as_tuple,
                metric_spec=metric_spec,
                time_range_constraint=predicate_pushdown_state.time_range_constraint,
                metric_source_node=output_node,
            )

        return output_node

    @mf_log_duration()
    def build_plan_for_distinct_values(
        self, query_spec: MetricFlowQuerySpec, optimizations: FrozenSet[DataflowPlanOptimization] = frozenset()
    ) -> DataflowPlan:
        """Generate a plan that would get the distinct values of a linkable instance.

        e.g. distinct listing__country_latest for bookings by listing__country_latest
        """
        option_set = DataflowPlanOptionSet(
            optimizations=frozenset(optimizations),
            output_group_by_metric_instances=False,
        )

        assert not query_spec.metric_specs, "Can't build distinct values plan with metrics."

        # Remove aliases for easier spec-matching. Will be added back in sink node.
        group_by_item_specs_without_aliases = query_spec.linkable_specs.without_aliases

        query_level_filter_specs: Sequence[WhereFilterSpec] = ()
        if len(query_spec.filter_intersection.where_filters) > 0:
            filter_spec_factory = WhereFilterSpecFactory(
                column_association_resolver=self._column_association_resolver,
                spec_resolution_lookup=query_spec.filter_spec_resolution_lookup
                or FilterSpecResolutionLookUp.empty_instance(),
                custom_grain_names=self._semantic_model_lookup.custom_granularity_names,
            )

            query_level_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
                filter_location=WhereFilterLocation.for_query(metric_references=tuple()),
                filter_intersection=query_spec.filter_intersection,
            )

        required_linkable_specs = self.__get_required_linkable_specs(
            queried_linkable_specs=group_by_item_specs_without_aliases, filter_specs=query_level_filter_specs
        )
        predicate_pushdown_state = PredicatePushdownState.create(
            time_range_constraint=query_spec.time_range_constraint,
            where_filter_specs=tuple(query_level_filter_specs),
        )
        dataflow_recipe = self._find_source_node_recipe(
            FindSourceNodeRecipeInput(
                simple_metric_input_specs=None,
                linkable_spec_set=required_linkable_specs,
                predicate_pushdown_state=predicate_pushdown_state,
                optimizations=option_set.optimizations,
            )
        )
        if not dataflow_recipe:
            raise UnableToSatisfyQueryError(f"Unable to join all items in request: {required_linkable_specs}")

        output_node = self._build_pre_aggregation_plan(
            source_node=dataflow_recipe.source_node,
            join_targets=dataflow_recipe.join_targets,
            specs_to_keep_for_aggregation=InstanceSpecSet.create_from_specs(
                group_by_item_specs_without_aliases.as_tuple
            ),
            custom_granularity_specs=required_linkable_specs.time_dimension_specs_with_custom_grain,
            where_filter_specs=query_level_filter_specs,
            time_range_constraint=query_spec.time_range_constraint,
            distinct=query_spec.apply_group_by,
        )

        if query_spec.min_max_only:
            output_node = MinMaxNode.create(parent_node=output_node)

        sink_node = self.build_sink_node(
            parent_node=output_node,
            value_mapping_bindings=self._bind_value_mappings(output_node, query_spec),
            order_by_specs=query_spec.order_by_specs,
            desired_output_metric_specs=query_spec.metric_specs,
            desired_output_group_by_item_specs=(
                query_spec.dimension_specs + query_spec.time_dimension_specs + query_spec.entity_specs
            ),
            limit=query_spec.limit,
        )
        plan = DataflowPlan(sink_nodes=[sink_node])
        return self._optimize_plan(plan=plan, option_set=option_set)

    def _bind_value_mappings(
        self, parent_node: DataflowPlanNode, query_spec: MetricFlowQuerySpec
    ) -> tuple[DimensionValueMappingBinding, ...]:
        """Use output instance lineage, never a dimension-name-only lookup."""
        if query_spec.bound_query_spec is not None:
            return ()
        if not query_spec.output_value_mapping_specs or not self._value_mapping_lookup.mapping_model_references:
            return ()
        instances = self._node_data_set_resolver.get_output_data_set(parent_node).instance_set.dimension_instances
        bindings = []
        for output_spec in query_spec.output_value_mapping_specs:
            matches = [item for item in instances if item.spec.with_alias(None) == output_spec.with_alias(None)]
            if len(matches) != 1 or len(matches[0].defined_from) != 1:
                raise DimensionValueMappingError("Ambiguous output dimension origin", {"dimension": str(output_spec)})
            mapping = self._value_mapping_lookup.get(matches[0].defined_from[0])
            if mapping is not None:
                bindings.append(DimensionValueMappingBinding(output_spec=output_spec, mapping=mapping))
        return tuple(bindings)

    @staticmethod
    def build_sink_node(
        parent_node: DataflowPlanNode,
        desired_output_metric_specs: Sequence[MetricSpec],
        desired_output_group_by_item_specs: Sequence[InstanceSpec],
        order_by_specs: Sequence[OrderBySpec],
        output_sql_table: Optional[SqlTable] = None,
        limit: Optional[int] = None,
        value_mapping_bindings: tuple[DimensionValueMappingBinding, ...] = (),
    ) -> DataflowPlanNode:
        """Adds order by / limit / alias / write nodes.

        Args:
            parent_node: The parent node to use for added nodes.
            desired_output_metric_specs: The metric specs with the desired aliases. This assumes that the output
            of the parent node contains the non-aliased versions of these specs.
            desired_output_group_by_item_specs: Similar to `desired_output_metric_specs` but for group-by-item specs.
            order_by_specs: If specified, add an order-by node using these specs.
            output_sql_table: If specified, add a node that writes the output to the given table.
            limit: If specified, add a node that limits the number of rows.

        Returns: A dataflow branch that represents the parent node with the added operations to produce a sink node.
        """
        sink_node = parent_node

        # 对完整报表排序和限行；此时仍是节点声明，不读取或截取实际数据行。
        if order_by_specs or limit:
            sink_node = OrderByLimitNode.create(order_by_specs=list(order_by_specs), limit=limit, parent_node=sink_node)

        output_specs = tuple(desired_output_metric_specs) + tuple(desired_output_group_by_item_specs)

        if any(spec != spec.with_alias(None) for spec in output_specs):
            sink_node = DataflowPlanBuilder._add_alias_node(
                sink_node, desired_output_metric_specs, desired_output_group_by_item_specs
            )

        if value_mapping_bindings:
            # Carry raw ordering through aliases so the outer SELECT preserves query ordering.
            output_by_unaliased: dict[InstanceSpec, InstanceSpec] = {
                spec.with_alias(None): spec for spec in output_specs
            }
            mapped_order = tuple(
                OrderBySpec(
                    instance_spec=output_by_unaliased.get(item.instance_spec.with_alias(None), item.instance_spec),
                    descending=item.descending,
                )
                for item in order_by_specs
            )
            sink_node = ApplyDimensionValueMappingsNode.create(sink_node, value_mapping_bindings, mapped_order)

        # 输出节点声明结果去向；即使名为 Write，explain() 也只生成执行计划而不执行写入。
        write_result_node: DataflowPlanNode
        if not output_sql_table:
            write_result_node = WriteToResultDataTableNode.create(parent_node=sink_node)
        else:
            write_result_node = WriteToResultTableNode.create(parent_node=sink_node, output_sql_table=output_sql_table)

        return write_result_node

    @staticmethod
    def _add_alias_node(
        parent_node: DataflowPlanNode,
        desired_output_metric_specs: Sequence[MetricSpec],
        desired_output_group_by_item_specs: Sequence[InstanceSpec],
    ) -> DataflowPlanNode:
        """Add a `AliasSpecsNode` that creates aliased instances in the output.

        The desired output specs specifies the alias to use for the spec. This assumes that `parent_node` outputs
        instances that have the target specs without the alias.
        """
        # Recreate metric_specs to remove auxiliary fields that will interfere with `AliasSpecsNode`.
        desired_output_metric_specs = tuple(
            MetricSpec.create(metric_spec.element_name, alias=metric_spec.alias)
            for metric_spec in desired_output_metric_specs
        )

        # Creates changes for output specs that have an alias.
        desired_output_specs: FrozenOrderedSet[InstanceSpec] = FrozenOrderedSet(
            itertools.chain(desired_output_metric_specs, desired_output_group_by_item_specs)
        )
        alias_changes: list[SpecToAlias] = []

        for desired_output_spec in desired_output_specs:
            if desired_output_spec != desired_output_spec.with_alias(None):
                # Add a change from non-aliased item -> aliased item.
                input_spec = desired_output_spec.with_alias(None)
                alias_changes.append(SpecToAlias(input_spec=input_spec, output_spec=desired_output_spec))

                # It's possible to query an item with and without an alias.
                # Since `AliasSpecsNode` does not pass the query item without the alias when making an
                # alias change, add the query item without the alias as an identity operation.
                if input_spec in desired_output_specs:
                    alias_changes.append(
                        SpecToAlias(input_spec=input_spec, output_spec=input_spec),
                    )

        return AliasSpecsNode.create(parent_node, alias_changes)

    @staticmethod
    def _contains_multihop_linkables(linkable_specs: Sequence[LinkableInstanceSpec]) -> bool:
        """Returns true if any of the linkable specs requires a multi-hop join to realize."""
        return any(len(x.entity_links) > 1 for x in linkable_specs)

    def _sort_by_suitability(self, nodes: Sequence[DataflowPlanNode]) -> Sequence[DataflowPlanNode]:
        """Sort nodes by the number of linkable specs.

        The lower the number of linkable specs means less aggregation required.
        这里只按节点已有的可关联项数量排序；真正比较方案时还会统计所需 JOIN 数。
        """

        def sort_function(node: DataflowPlanNode) -> int:
            data_set = self._node_data_set_resolver.get_output_data_set(node)
            return len(data_set.instance_set.spec_set.linkable_specs)

        return sorted(nodes, key=sort_function)

    def _select_source_nodes_with_simple_metric_inputs(
        self, input_specs: Set[SimpleMetricInputSpec], source_nodes: Sequence[DataflowPlanNode]
    ) -> Sequence[DataflowPlanNode]:
        """保留同时提供全部指标输入的源节点，作为指标查询的左侧起点。"""
        nodes = []
        input_spec_set = set(input_specs)
        for source_node in source_nodes:
            input_specs_in_node = self._node_data_set_resolver.get_output_data_set(
                source_node
            ).instance_set.spec_set.simple_metric_input_specs
            if input_spec_set.intersection(set(input_specs_in_node)) == input_spec_set:
                nodes.append(source_node)
        return nodes

    def _select_source_nodes_with_linkable_specs(
        self, linkable_specs: LinkableSpecSet, source_nodes: Sequence[DataflowPlanNode]
    ) -> Sequence[DataflowPlanNode]:
        """无指标查询时，保留至少包含一个所需可关联项的源节点作为左侧候选。"""
        # Use a dictionary to dedupe for consistent ordering.
        selected_nodes: Dict[DataflowPlanNode, None] = {}

        # TODO: Add support for no-metrics queries for custom grains without a join (i.e., select directly from time spine).
        linkable_specs_set = set(linkable_specs.as_tuple)
        for source_node in source_nodes:
            output_spec_set = self._node_data_set_resolver.get_output_data_set(source_node).instance_set.spec_set
            all_linkable_specs_in_node = set(output_spec_set.linkable_specs)
            requested_linkable_specs_in_node = linkable_specs_set.intersection(all_linkable_specs_in_node)
            if requested_linkable_specs_in_node:
                selected_nodes[source_node] = None

        return tuple(selected_nodes.keys())

    def _find_non_additive_dimension_in_linkable_specs(
        self,
        agg_time_dimension: TimeDimensionReference,
        linkable_specs: Sequence[LinkableInstanceSpec],
        non_additive_dimension_spec: NonAdditiveDimensionSpec,
    ) -> Optional[TimeDimensionSpec]:
        """Finds the TimeDimensionSpec matching the non_additive_dimension_spec, if any."""
        queried_time_dimension_spec: Optional[LinkableInstanceSpec] = None
        for linkable_spec in linkable_specs:
            dimension_name_match = linkable_spec.element_name == non_additive_dimension_spec.name
            metric_time_match = (
                non_additive_dimension_spec.name == agg_time_dimension.element_name
                and linkable_spec.element_name == self._metric_time_dimension_reference.element_name
            )
            if dimension_name_match or metric_time_match:
                queried_time_dimension_spec = linkable_spec
                break
        assert queried_time_dimension_spec is None or isinstance(
            queried_time_dimension_spec, TimeDimensionSpec
        ), "Non-additive dimension can only be a time dimension, if specified."
        return queried_time_dimension_spec

    def _find_source_node_recipe(
        self, find_source_node_recipe_input: FindSourceNodeRecipeInput
    ) -> Optional[SourceNodeRecipe]:
        """Find the most suitable source nodes to satisfy the requested specs, as well as how to join them."""
        # 缓存包装对象存在而其中 recipe 为 None，表示此前已搜索过但没有可行方案。
        result = self._cache.get_find_source_node_recipe_result(find_source_node_recipe_input)
        if result is not None:
            return result.source_node_recipe
        source_node_recipe = self._find_source_node_recipe_non_cached(find_source_node_recipe_input)
        self._cache.set_find_source_node_recipe_result(
            find_source_node_recipe_input, FindSourceNodeRecipeResult(source_node_recipe)
        )
        return source_node_recipe

    def _find_source_node_recipe_non_cached(
        self, find_source_node_recipe_input: FindSourceNodeRecipeInput
    ) -> Optional[SourceNodeRecipe]:
        """搜索左侧源与补齐维度的 JOIN 方案；缓存由外层 _find_source_node_recipe() 负责。

        输入中的 simple_metric_input_specs 限定左侧必须有的聚合前指标列；
        linkable_spec_set 包含查询分组和过滤等步骤所需的可关联项。
        返回 SourceNodeRecipe 供后续构建 JoinOnEntitiesNode 和聚合分支，
        找不到能满足全部所需项的方案时返回 None。
        """
        linkable_spec_set = find_source_node_recipe_input.linkable_spec_set
        predicate_pushdown_state = find_source_node_recipe_input.predicate_pushdown_state
        simple_metric_input_specs = find_source_node_recipe_input.simple_metric_input_specs

        # 左侧候选负责提供指标输入；右侧候选负责补齐左侧缺少的分组维度。
        candidate_nodes_for_left_side_of_join: List[DataflowPlanNode] = []
        candidate_nodes_for_right_side_of_join: List[DataflowPlanNode] = []

        # Replace any custom granularities with their base granularities. The custom granularity will be joined in
        # later, since custom granularities cannot be satisfied by source nodes. But we will need the dimension at
        # base granularity from the source node in order to join to the appropriate time spine later.
        # 因此本方法只验证基础粒度能否从源取得，自定义粒度在后续聚合前步骤补接。
        linkable_specs_to_satisfy = linkable_spec_set.replace_custom_granularity_with_base_granularity()
        linkable_specs_to_satisfy_tuple = linkable_specs_to_satisfy.as_tuple
        if simple_metric_input_specs:
            # 指标查询：事实源必须提供全部输入值；右侧模型可补维度，默认保留左侧事实行。
            candidate_nodes_for_right_side_of_join += self._source_node_set.source_nodes_for_metric_queries
            candidate_nodes_for_left_side_of_join += self._select_source_nodes_with_simple_metric_inputs(
                input_specs=set(simple_metric_input_specs),
                source_nodes=self._source_node_set.source_nodes_for_metric_queries,
            )
            default_join_type = SqlJoinType.LEFT_OUTER
        else:
            # 纯分组项查询没有指标事实源，可从任一包含请求项的模型起步。
            candidate_nodes_for_right_side_of_join += list(self._source_node_set.source_nodes_for_group_by_item_queries)
            candidate_nodes_for_left_side_of_join += list(
                self._select_source_nodes_with_linkable_specs(
                    linkable_specs=linkable_specs_to_satisfy,
                    source_nodes=self._source_node_set.source_nodes_for_group_by_item_queries,
                )
            )
            # If metric_time is requested without metrics, choose appropriate time spine node to select those values from.
            if linkable_specs_to_satisfy.metric_time_specs:
                # 无指标源时，metric_time 也可直接由时间脊提供。
                time_spine_nodes = self._choose_time_spine_metric_time_nodes(
                    linkable_specs_to_satisfy.metric_time_specs
                )
                candidate_nodes_for_right_side_of_join += list(time_spine_nodes)
                candidate_nodes_for_left_side_of_join += list(time_spine_nodes)
            default_join_type = SqlJoinType.FULL_OUTER

        logger.debug(
            LazyFormat(
                lambda: f"Starting search with {len(candidate_nodes_for_left_side_of_join)} potential source nodes on the left "
                f"side of the join, and {len(candidate_nodes_for_right_side_of_join)} potential nodes on the right side "
                f"of the join."
            )
        )
        start_time = time.perf_counter()

        node_processor = PreJoinNodeProcessor(
            semantic_model_lookup=self._semantic_model_lookup,
            node_data_set_resolver=self._node_data_set_resolver,
        )

        if predicate_pushdown_state.has_pushdown_potential and default_join_type is not SqlJoinType.FULL_OUTER:
            # TODO: encapsulate join type and distinct values state and eventually move this to a DataflowPlanOptimizer
            # This works today because all of our subsequent join configuration operations preserve the join type
            # as-is, or else switch it to a CROSS JOIN or INNER JOIN type, both of which are safe for predicate
            # pushdown. However, there is currently no way to enforce that invariant, so we will need to move
            # to a model where we evaluate the join nodes themselves and decide on whether or not to push down
            # the predicate. This will be much more straightforward once we finish encapsulating our existing
            # time range constraint pushdown controls into this mechanism.
            # 仅改写左侧候选；FULL OUTER JOIN 下提前过滤可能改变应保留的右侧行。
            candidate_nodes_for_left_side_of_join = list(
                node_processor.apply_matching_filter_predicates(
                    source_nodes=candidate_nodes_for_left_side_of_join,
                    predicate_pushdown_state=predicate_pushdown_state,
                    metric_time_dimension_reference=self._metric_time_dimension_reference,
                )
            )

        # 右侧只需保留可能提供目标维度或连接实体的节点，减少后面的配对搜索。
        candidate_nodes_for_right_side_of_join = node_processor.remove_unnecessary_nodes(
            desired_linkable_specs=linkable_specs_to_satisfy_tuple,
            nodes=candidate_nodes_for_right_side_of_join,
            metric_time_dimension_reference=self._metric_time_dimension_reference,
            time_spine_metric_time_nodes=self._source_node_set.time_spine_metric_time_nodes_tuple,
        )
        logger.debug(
            LazyFormat(
                lambda: f"After removing unnecessary nodes, there are {len(candidate_nodes_for_right_side_of_join)} candidate "
                f"nodes for the right side of the join"
            )
        )
        # TODO: test multi-hop with custom grains
        if DataflowPlanBuilder._contains_multihop_linkables(linkable_specs_to_satisfy_tuple):
            # 如 user__device__platform，先把中间与末端模型拼成可供左侧连接的右侧节点。
            candidate_nodes_for_right_side_of_join = list(
                node_processor.add_multi_hop_joins(
                    desired_linkable_specs=linkable_specs_to_satisfy_tuple,
                    nodes=candidate_nodes_for_right_side_of_join,
                    join_type=default_join_type,
                )
            )
            logger.debug(
                LazyFormat(
                    lambda: f"After adding multi-hop nodes, there are {len(candidate_nodes_for_right_side_of_join)} candidate "
                    f"nodes for the right side of the join:\n"
                    f"{mf_pformat(candidate_nodes_for_right_side_of_join)}"
                )
            )

        # If there are MetricGroupBys in the requested linkable specs, build source nodes to satisfy them.
        # We do this at query time instead of during usual source node generation because the number of potential
        # MetricGroupBy source nodes could be extremely large (and potentially slow).
        logger.debug(
            LazyFormat(
                lambda: f"Building source nodes for group by metrics: {linkable_specs_to_satisfy.group_by_metric_specs}"
            )
        )
        for group_by_metric_spec in linkable_specs_to_satisfy.group_by_metric_specs:
            # 按指标分组的候选随查询生成，避免预先枚举所有指标组合。
            query_output_node = self._build_query_output_node(
                query_spec=self._source_node_builder.build_source_node_inputs_for_group_by_metric(group_by_metric_spec),
                option_set=DataflowPlanOptionSet(
                    optimizations=find_source_node_recipe_input.optimizations,
                    output_group_by_metric_instances=True,
                ),
            )
            logger.debug(
                LazyFormat(
                    "Generated output node for group-by metric",
                    group_by_metric_spec=group_by_metric_spec,
                    query_output_node=lambda: query_output_node.structure_text(),
                )
            )

            candidate_nodes_for_right_side_of_join.append(query_output_node)

        logger.debug(LazyFormat(lambda: f"Processing nodes took: {time.perf_counter()-start_time:.2f}s"))

        # 对每个左侧候选检查：维度本地已有、可通过 JOIN 取得，还是无法取得。
        node_evaluator = NodeEvaluatorForLinkableInstances(
            semantic_model_lookup=self._semantic_model_lookup,
            nodes_available_for_joins=self._sort_by_suitability(candidate_nodes_for_right_side_of_join),
            node_data_set_resolver=self._node_data_set_resolver,
            time_spine_metric_time_nodes=self._source_node_set.time_spine_metric_time_nodes_tuple,
        )

        # Dict from the node that contains the source node to the evaluation results.
        node_to_evaluation: Dict[DataflowPlanNode, LinkableInstanceSatisfiabilityEvaluation] = {}

        for node in self._sort_by_suitability(candidate_nodes_for_left_side_of_join):
            data_set = self._node_data_set_resolver.get_output_data_set(node)

            if simple_metric_input_specs:
                # 下推可能包裹源节点；再次检查输出中仍有全部指标输入。
                missing_specs = [
                    spec
                    for spec in simple_metric_input_specs
                    if spec not in data_set.instance_set.spec_set.simple_metric_input_specs
                ]
                if missing_specs:
                    logger.debug(
                        LazyFormat(
                            "Skipping evaluation of the node since it does not have all input specs",
                            node=lambda: node.structure_text(),
                            missing_specs=missing_specs,
                        )
                    )
                    continue

            logger.debug(
                LazyFormat(
                    lambda: f"Evaluating candidate node for the left side of the join:\n{mf_indent(mf_pformat(node.structure_text()))}"
                )
            )

            start_time = time.perf_counter()
            evaluation = node_evaluator.evaluate_node(
                left_node=node,
                required_linkable_specs=list(linkable_specs_to_satisfy_tuple),
                default_join_type=default_join_type,
            )
            logger.debug(LazyFormat(lambda: f"Evaluation of {node} took {time.perf_counter() - start_time:.2f}s"))

            logger.debug(
                LazyFormat(
                    lambda: "Evaluation for source node:"
                    + mf_indent(f"\nnode:\n{mf_indent(node.structure_text())}")
                    + mf_indent(f"\nevaluation:\n{mf_indent(mf_pformat(evaluation))}")
                )
            )

            if len(evaluation.unjoinable_linkable_specs) > 0:
                # 有一个分组/过滤依赖项既不在左侧也无法合法 JOIN，就不能用这个起点。
                logger.debug(
                    LazyFormat(
                        lambda: f"Skipping {node.node_id} since it contains un-joinable specs: "
                        f"{evaluation.unjoinable_linkable_specs}"
                    )
                )
                continue

            num_joins_required = len(evaluation.join_recipes)
            logger.debug(
                LazyFormat(
                    lambda: f"Found candidate with node ID '{node.node_id}' with {num_joins_required} joins required."
                )
            )

            node_to_evaluation[node] = evaluation

            # Since are evaluating nodes with the lowest cost first, if we find one without requiring any joins, then
            # this is going to be the lowest cost solution.
            # 零 JOIN 已是此处按 JOIN 数比较的下界，可以提前结束；排序本身不是完整成本模型。
            if len(evaluation.join_recipes) == 0:
                logger.debug(
                    LazyFormat(lambda: "Not evaluating other nodes since we found one that doesn't require joins")
                )
                break

        logger.debug(LazyFormat(lambda: f"Found {len(node_to_evaluation)} candidate source nodes."))

        if len(node_to_evaluation) > 0:
            # Find evaluation with lowest number of joins.
            # 这里只比较可行方案的 JOIN 数；每个方案内的右侧选择由评估器贪心完成。
            node_with_lowest_cost_plan = min(
                node_to_evaluation, key=lambda node: len(node_to_evaluation[node].join_recipes)
            )
            evaluation = node_to_evaluation[node_with_lowest_cost_plan]

            logger.debug(
                LazyFormat(
                    lambda: "Lowest cost plan is:"
                    + mf_indent(f"\nnode:\n{mf_indent(node_with_lowest_cost_plan.structure_text())}")
                    + mf_indent(f"\nevaluation:\n{mf_indent(mf_pformat(evaluation))}")
                    + mf_indent(f"\njoins: {len(node_to_evaluation[node_with_lowest_cost_plan].join_recipes)}")
                )
            )

            # Nodes containing the linkable instances will be joined to the source node, so these
            # entities will need to be present in the source node.
            # 源侧实体键与分区列即使不出现在最终查询结果中，也不能在 JOIN 前被裁掉。
            required_local_entity_specs = tuple(
                EntitySpec.create_from_reference(x.join_on_entity) for x in evaluation.join_recipes if x.join_on_entity
            )
            # Same thing with partitions.
            required_local_dimension_specs = tuple(
                y.start_node_dimension_spec for x in evaluation.join_recipes for y in x.join_on_partition_dimensions
            )
            required_local_time_dimension_specs = tuple(
                y.start_node_time_dimension_spec
                for x in evaluation.join_recipes
                for y in x.join_on_partition_time_dimensions
            )
            # 把选中的起点、需保留的 JOIN 键和关联方案交给后续聚合构建步骤。
            return SourceNodeRecipe(
                source_node=node_with_lowest_cost_plan,
                required_local_linkable_specs=LinkableSpecSet.create_from_specs(
                    evaluation.local_linkable_specs
                    + required_local_entity_specs
                    + required_local_dimension_specs
                    + required_local_time_dimension_specs
                ),
                join_linkable_instances_recipes=node_to_evaluation[node_with_lowest_cost_plan].join_recipes,
                all_linkable_specs_required_for_source_nodes=linkable_specs_to_satisfy,
            )

        logger.error(LazyFormat(lambda: "No recipe could be constructed."))
        return None

    def build_computed_metrics_node(
        self,
        metric_spec: MetricSpec,
        aggregated_node: Union[AggregateSimpleMetricInputsNode, DataflowPlanNode],
        aggregated_to_elements: Set[LinkableInstanceSpec],
        option_set: DataflowPlanOptionSet,
    ) -> ComputeMetricsNode:
        """Builds a ComputeMetricsNode from aggregated inputs."""
        # 将已聚合的 SimpleMetricInputSpec 转为最终 MetricSpec；分组粒度随节点传递，并非重新聚合。
        return ComputeMetricsNode.create(
            parent_node=aggregated_node,
            computed_metric_specs=[metric_spec],
            passthrough_metric_specs=(),
            output_group_by_metric_instances=option_set.output_group_by_metric_instances,
            aggregated_to_elements=aggregated_to_elements,
        )

    def _build_input_recipes_for_conversion_metric(
        self,
        metric_reference: MetricReference,
        conversion_type_params: ConversionTypeParams,
        filter_spec_factory: WhereFilterSpecFactory,
        descendant_filter_specs: Sequence[WhereFilterSpec],
        queried_linkable_specs: LinkableSpecSet,
    ) -> Tuple[SimpleMetricRecipe, SimpleMetricRecipe]:
        """Return base / conversion recipes for computing a conversion metric."""
        metric = self._metric_lookup.get_metric(metric_reference)
        if metric.type is not MetricType.CONVERSION:
            raise ValueError("This should only be called for conversion metrics.")

        assert conversion_type_params.base_metric is not None, "A conversion metric must have a base metric."
        assert (
            conversion_type_params.conversion_metric is not None
        ), "A conversion metric must have a conversion metric."

        # The filter attached to the base metric at the point where it's referenced as a conversion input (e.g.
        # `base_metric: {name: ..., filter: ...}`) is distinct from that metric's own definition-level filter, and
        # is otherwise never converted into WhereFilterSpecs, so it has to be resolved here.
        base_metric_input_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
            filter_location=WhereFilterLocation.for_input_metric(
                input_metric_reference=conversion_type_params.base_metric.as_reference
            ),
            filter_intersection=conversion_type_params.base_metric.filter,
        )

        base_simple_metric_recipe, conversion_simple_metric_recipe = [
            self._build_simple_metric_recipe(
                filter_spec_factory=filter_spec_factory,
                simple_metric_input=self._manifest_object_lookup.simple_metric_name_to_input[input_metric.name],
                cumulative_description=None,
                queried_linkable_specs=queried_linkable_specs,
                child_metric_offset_window=None,
                child_metric_offset_to_grain=None,
                additional_filter_specs=additional_filter_specs,
            )
            # Filters should only be applied to base metrics.
            for input_metric, additional_filter_specs in [
                (
                    conversion_type_params.base_metric,
                    tuple(descendant_filter_specs) + tuple(base_metric_input_filter_specs),
                ),
                (conversion_type_params.conversion_metric, ()),
            ]
        ]

        return base_simple_metric_recipe, conversion_simple_metric_recipe

    def _build_simple_metric_recipe(
        self,
        simple_metric_input: SimpleMetricInput,
        queried_linkable_specs: LinkableSpecSet,
        child_metric_offset_window: Optional[TimeWindow],
        child_metric_offset_to_grain: Optional[TimeGranularity],
        cumulative_description: Optional[CumulativeDescription],
        filter_spec_factory: WhereFilterSpecFactory,
        additional_filter_specs: Sequence[WhereFilterSpec],
    ) -> SimpleMetricRecipe:
        """Return the recipe required to compute the simple metric with modifications as specified by args.

        "child" refers to the derived metric that uses the metric specified by metric_reference in the definition.
        descendant_filter_specs includes all filter specs required to compute the metric in the query. This includes the
        filters in the query and any filter in the definition of metrics in between.

        本方法只整理计算步骤，不执行聚合或生成 SQL；时间偏移和时间脊会改变过滤位置。
        """
        # 仅保留查询中属于此指标聚合时间轴的时间维度，其他时间维度不能用来安排偏移和时间脊。
        queried_agg_time_dimension_specs = FrozenOrderedSet(queried_linkable_specs.time_dimension_specs).intersection(
            self._metric_lookup.get_aggregation_time_dimension_specs(
                metric_reference=MetricReference(simple_metric_input.name),
            )
        )

        # 定义级过滤与调用链传入的过滤分开解析；后者可包含查询条件及上层派生指标的条件。
        metric_defined_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
            filter_location=WhereFilterLocation.for_metric(simple_metric_input.metric_reference),
            filter_intersection=simple_metric_input.filter,
        )

        # 按整条过滤规格引用的维度分类，不拆解 SQL 表达式；纯时间条件可交给时间脊处理。
        metric_filter_split = self._query_helper.split_filters_by_aggregation_time_dimension_references(
            metric_reference=simple_metric_input.metric_reference,
            filter_specs=metric_defined_filter_specs,
        )

        # Filters in `additional_filter_specs` are handled differently in join-to-time-spine case.
        additional_filter_split = self._query_helper.split_filters_by_aggregation_time_dimension_references(
            metric_reference=simple_metric_input.metric_reference,
            filter_specs=additional_filter_specs,
        )

        filters_with_only_agg_time_dimension_references = FrozenOrderedSet(
            itertools.chain(
                metric_filter_split.filters_with_only_agg_time_dimension_references,
                additional_filter_split.filters_with_only_agg_time_dimension_references,
            )
        )

        # Defaults in the case where there is no time offset or time-spine join.
        # 默认先过滤后聚合，无延迟过滤。请求的起止日期由后续构建函数的下推状态单独携带。
        pre_aggregation_filter_specs = tuple(
            itertools.chain(
                metric_defined_filter_specs,
                additional_filter_specs,
            )
        )
        deferred_filter_specs: tuple[WhereFilterSpec, ...] = ()

        before_aggregation_time_spine_join_description = None
        after_aggregation_time_spine_join_description = None

        # Handle time offset case.
        if child_metric_offset_window is not None or child_metric_offset_to_grain is not None:
            time_spine_filters = tuple(filters_with_only_agg_time_dimension_references)

            # Since filters referencing only aggregation time dimensions are applied to the time spine,
            # those don't need to be added pre-aggregation since the filtered time-spine + inner join
            # effectively applies the filters.
            pre_aggregation_filter_specs = tuple(
                itertools.chain(
                    metric_filter_split.filters_without_agg_time_dimension_references,
                    additional_filter_split.filters_without_agg_time_dimension_references,
                    # It is incorrect to apply filters referencing both aggregation time dimensions and non-aggregation
                    # time dimensions. However, this reproduces existing behavior until a fix can be made.
                    metric_filter_split.filters_with_mixed_references,
                    additional_filter_split.filters_with_mixed_references,
                )
            )

            if child_metric_offset_window is not None:
                offset_grain_name = child_metric_offset_window.granularity
                if ExpandedTimeGranularity.is_standard_granularity_name(offset_grain_name):
                    offset_grain = ExpandedTimeGranularity.from_time_granularity(TimeGranularity(offset_grain_name))
                else:
                    offset_grain = ExpandedTimeGranularity(
                        name=offset_grain_name,
                        base_granularity=self._get_base_grain_for_custom_grain(offset_grain_name),
                    )
            else:
                assert (
                    child_metric_offset_to_grain is not None
                ), "Offset to grain must be specified if no offset window is specified."
                offset_grain = ExpandedTimeGranularity.from_time_granularity(child_metric_offset_to_grain)

            # Determine the smallest queried agg time dimension grain (this is the grain we'll aggregate to)
            if len(queried_agg_time_dimension_specs) == 0:
                raise ValueError(
                    LazyFormat(
                        "No agg_time_dimension requested in offset metric query. This should have been validated earlier.",
                        simple_metric_input=simple_metric_input,
                        queried_linkable_specs=queried_linkable_specs,
                    )
                )
            smallest_queried_agg_time_grain = self._sort_by_base_granularity(queried_agg_time_dimension_specs)[
                0
            ].time_granularity

            # If the smallest queried grain is less than or equal to the offset grain, join after aggregation.
            # Otherwise, the grain needed for offset will not be available anymore, so join before aggregation.
            join_to_time_spine_description = JoinToTimeSpineDescription(
                join_type=SqlJoinType.INNER,
                offset_window=child_metric_offset_window,
                offset_to_grain=child_metric_offset_to_grain,
                time_spine_filter_specs=time_spine_filters,
            )
            if (
                offset_grain
                and smallest_queried_agg_time_grain
                # We can't know if the custom grain, once aggregated, will be larger or smaller than the offset grain.
                and not smallest_queried_agg_time_grain.is_custom_granularity
                # Custom offset windows have special logic handled later.
                and not offset_grain.is_custom_granularity
                # If queried grain > offset grain, offset grain won't be available after aggregation.
                and smallest_queried_agg_time_grain.base_granularity.to_int() <= offset_grain.base_granularity.to_int()
                # Special case: WEEK does not roll up to the larger granularities cleanly, so we can't apply WEEK
                # aggregation before offset_to_grain join.
                and not (
                    smallest_queried_agg_time_grain.base_granularity is TimeGranularity.WEEK
                    and child_metric_offset_to_grain
                )
            ):
                after_aggregation_time_spine_join_description = join_to_time_spine_description
            else:
                before_aggregation_time_spine_join_description = join_to_time_spine_description

            # The below update to `deferred_filter_specs` reproduces a bug where filters are re-applied for time-offset
            # joins. Since time-offset joins use an inner join, new rows cannot be produced by the join and filters
            # do not need to be reapplied. The below will be removed in the bug fix PR.

            deferred_filter_specs = tuple(
                filter_spec
                for filter_spec in itertools.chain(
                    additional_filter_split.filters_without_agg_time_dimension_references,
                    additional_filter_split.filters_with_mixed_references,
                )
                if set(filter_spec.linkable_specs).issubset(queried_linkable_specs)
            )

        # Handle case without `join_to_timespine` set.
        # 普通 order_lines 在此返回；calendar_order_lines 按天查询时才继续安排聚合后的时间脊关联。
        if not (simple_metric_input.join_to_timespine and (len(queried_agg_time_dimension_specs) > 0)):
            return SimpleMetricRecipe(
                simple_metric_input=simple_metric_input,
                cumulative_description=cumulative_description,
                before_aggregation_time_spine_join_description=before_aggregation_time_spine_join_description,
                after_aggregation_time_spine_join_description=after_aggregation_time_spine_join_description,
                pre_aggregation_filter_specs=pre_aggregation_filter_specs,
                queried_linkable_specs=queried_linkable_specs,
                queried_agg_time_dimension_specs=queried_agg_time_dimension_specs.as_frozen(),
                deferred_filter_specs=deferred_filter_specs,
            )

        # Handle case with `join_to_timespine` set.

        # Comments below copied from prior implementation.
        # * Simple metrics configured to join to time spine will join to time spine after aggregation using
        #   LEFT OUTER JOIN.
        # * If there's no agg_time_dimension in the query, skip time spine join since all time will be aggregated.
        # * If we already need to join to time spine after aggregation due to offset, and the simple metric is also
        #   configured to join to time spine, update to use LEFT OUTER JOIN.

        if after_aggregation_time_spine_join_description is not None:
            after_aggregation_time_spine_join_description = JoinToTimeSpineDescription(
                join_type=SqlJoinType.LEFT_OUTER,
                offset_window=after_aggregation_time_spine_join_description.offset_window,
                offset_to_grain=after_aggregation_time_spine_join_description.offset_to_grain,
                time_spine_filter_specs=tuple(filters_with_only_agg_time_dimension_references),
            )
        else:
            after_aggregation_time_spine_join_description = JoinToTimeSpineDescription(
                join_type=SqlJoinType.LEFT_OUTER,
                offset_window=None,
                offset_to_grain=None,
                time_spine_filter_specs=tuple(filters_with_only_agg_time_dimension_references),
            )

        # Since new rows might have been added due to time spine join, re-apply constraints here. Only re-apply filters
        # for specs that are also in the queried specs, since those are the only ones that could change after the time
        # spine join. Exclude filters that contain only metric_time or an agg time dimension, since were already applied
        # to the time spine table.
        # Filters in `metric_where_filter_specs` don't need to be applied since those should have been applied in
        # `source_node`

        # An example where new rows can be added is if the time spine contains dates that are not present in the source.
        # In that case, the result can contain rows where a group-by item (referenced by the filter) has NULL values.
        # The new rows with the NULL values have to be reevaluated by the filter.
        deferred_filter_specs = tuple(
            filter_spec
            for filter_spec in itertools.chain(
                additional_filter_split.filters_without_agg_time_dimension_references,
                additional_filter_split.filters_with_mixed_references,
            )
            if set(filter_spec.linkable_specs).issubset(queried_linkable_specs)
        )

        return SimpleMetricRecipe(
            simple_metric_input=simple_metric_input,
            cumulative_description=cumulative_description,
            before_aggregation_time_spine_join_description=before_aggregation_time_spine_join_description,
            after_aggregation_time_spine_join_description=after_aggregation_time_spine_join_description,
            pre_aggregation_filter_specs=pre_aggregation_filter_specs,
            queried_linkable_specs=queried_linkable_specs,
            queried_agg_time_dimension_specs=queried_agg_time_dimension_specs.as_frozen(),
            deferred_filter_specs=deferred_filter_specs,
        )

    def _build_input_metric_specs_for_derived_metric(
        self,
        metric_reference: MetricReference,
        filter_spec_factory: WhereFilterSpecFactory,
    ) -> Sequence[MetricSpec]:
        """Return the metric specs referenced by the metric. Current use case is for derived metrics."""
        metric = self._metric_lookup.get_metric(metric_reference)
        input_metric_specs: List[MetricSpec] = []

        for input_metric in metric.input_metrics:
            where_filter_specs = tuple(
                filter_spec_factory.create_from_where_filter_intersection(
                    filter_location=WhereFilterLocation.for_input_metric(
                        input_metric_reference=input_metric.as_reference
                    ),
                    filter_intersection=input_metric.filter,
                )
            )

            input_metric_offset_to_grain: Optional[TimeGranularity] = None
            if input_metric.offset_to_grain is not None:
                input_metric_offset_to_grain = error_if_not_standard_grain(
                    context=f"Metric({metric.name}).InputMetric({input_metric.name}).offset_to_grain",
                    input_granularity=input_metric.offset_to_grain,
                )

            spec = MetricSpec.create(
                element_name=input_metric.name,
                where_filter_specs=where_filter_specs,
                alias=input_metric.alias,
                offset_window=(
                    TimeWindow(
                        count=input_metric.offset_window.count,
                        granularity=input_metric.offset_window.granularity,
                    )
                    if input_metric.offset_window
                    else None
                ),
                offset_to_grain=input_metric_offset_to_grain,
            )
            input_metric_specs.append(spec)
        return tuple(input_metric_specs)

    def build_aggregated_simple_metric_input(
        self,
        simple_metric_recipe: SimpleMetricRecipe,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
        source_node_recipe: Optional[SourceNodeRecipe] = None,
    ) -> DataflowPlanNode:
        """Returns a node where the simple-metric inputs are aggregated by the linkable specs and filtered.

        This might be a node representing a single aggregation over one semantic model, or a node representing
        a composite set of aggregations originating from multiple semantic models, and joined into a single
        aggregated set.

        普通简单指标走下方 _build_aggregated_simple_metric_input()，特殊时间配置可增加时间脊步骤。
        """
        return self._build_aggregated_simple_metric_input(
            simple_metric_recipe=simple_metric_recipe,
            predicate_pushdown_state=predicate_pushdown_state,
            option_set=option_set,
            source_node_recipe=source_node_recipe,
        )

    def __get_required_linkable_specs(
        self,
        queried_linkable_specs: LinkableSpecSet,
        filter_specs: Sequence[WhereFilterSpec],
        spec_properties: Optional[SimpleMetricInputSpecProperties] = None,
    ) -> LinkableSpecSet:
        """Get all required linkable specs for this query, including extraneous linkable specs.

        Extraneous linkable specs are specs that are used in this phase that should not show up in the final result
        unless it was already a requested spec in the query, e.g., a linkable spec used in where constraint is extraneous.

        例如按国家分组、按客户等级过滤时，客户等级也得先从源或 JOIN 取得；
        _build_pre_aggregation_plan() 在过滤后会把它从聚合输入中去掉。
        """
        linkable_spec_sets_to_merge: List[LinkableSpecSet] = []
        for filter_spec in filter_specs:
            linkable_spec_sets_to_merge.append(LinkableSpecSet.create_from_specs(filter_spec.linkable_specs))

        if spec_properties is not None:
            non_additive_dimension_spec = spec_properties.non_additive_dimension_spec if spec_properties else None
            if non_additive_dimension_spec is not None:
                agg_time_dimension_grain = spec_properties.agg_time_dimension_grain
                linkable_spec_sets_to_merge.append(
                    LinkableSpecSet.create_from_specs(
                        non_additive_dimension_spec.linkable_specs(agg_time_dimension_grain)
                    )
                )

        extraneous_linkable_specs = LinkableSpecSet.merge_iterable(linkable_spec_sets_to_merge).dedupe()
        required_linkable_specs = queried_linkable_specs.merge(extraneous_linkable_specs).dedupe()

        # Custom grains require joining to their base grain, so add base grain to extraneous specs.
        if required_linkable_specs.time_dimension_specs_with_custom_grain:
            base_grain_set = LinkableSpecSet.create_from_specs(
                [spec.with_base_grain() for spec in required_linkable_specs.time_dimension_specs_with_custom_grain]
            )
            extraneous_linkable_specs = extraneous_linkable_specs.merge(base_grain_set).dedupe()
            required_linkable_specs = required_linkable_specs.merge(extraneous_linkable_specs).dedupe()

        return required_linkable_specs

    def _build_time_spine_join_node_for_after_aggregation(
        self,
        join_description: JoinToTimeSpineDescription,
        source_node: DataflowPlanNode,
        queried_agg_time_dimension_specs: Sequence[TimeDimensionSpec],
        time_range_constraint: Optional[TimeRangeConstraint],
    ) -> DataflowPlanNode:
        """Build a node that joins the time spine to the aggregated input for the given simple metric.

        查询粒度保留了偏移所需的时间粒度时，先聚合再按时间脊对齐；
        join_description 决定 INNER 偏移或 LEFT OUTER 日期补齐。

        Args:
            join_description: Describes how to join the time spine.
            source_node: The node that has the aggregated input for the metric.
            queried_agg_time_dimension_specs: The group-by-item specs in the query that are aggregation time dimensions
            for the metric.
            filters that are specified in the query, or when building a derived metric, the filters specified in the
            derived metric.
            time_range_constraint: The time range that should be filtered.

        Returns: A sub-DAG with the time-spine join and appropriate filters.
        """
        join_spec = self._sort_by_base_granularity(queried_agg_time_dimension_specs)[0]
        time_spine_node = self._build_time_spine_node(
            queried_time_spine_specs=queried_agg_time_dimension_specs,
            time_range_constraint=time_range_constraint,
            where_filter_specs=join_description.time_spine_filter_specs,
            join_on_time_dimension_spec=join_spec,
        )
        output_node: DataflowPlanNode = JoinToTimeSpineNode.create(
            metric_source_node=source_node,
            time_spine_node=time_spine_node,
            requested_agg_time_dimension_specs=queried_agg_time_dimension_specs,
            join_on_time_dimension_spec=join_spec,
            join_type=join_description.join_type,
            standard_offset_window=join_description.standard_offset_window,
            offset_to_grain=join_description.offset_to_grain,
        )

        # TODO: this will break if you query by agg_time_dimension but apply a time constraint on metric_time.
        # To fix when enabling time range constraints for agg_time_dimension.
        if queried_agg_time_dimension_specs and time_range_constraint is not None:
            output_node = ConstrainTimeRangeNode.create(
                parent_node=output_node, time_range_constraint=time_range_constraint
            )
        return output_node

    def _build_time_spine_join_node_for_nested_offset(
        self,
        queried_agg_time_dimension_specs: Tuple[TimeDimensionSpec, ...],
        queried_linkable_specs: Tuple[LinkableInstanceSpec, ...],
        metric_spec: MetricSpec,
        time_range_constraint: Optional[TimeRangeConstraint],
        metric_source_node: DataflowPlanNode,
    ) -> DataflowPlanNode:
        # TODO: nested custom offset window plans
        join_spec = self._sort_by_base_granularity(queried_agg_time_dimension_specs)[0]
        time_spine_node = self._build_time_spine_node(
            queried_time_spine_specs=queried_agg_time_dimension_specs,
            custom_offset_window=metric_spec.custom_offset_window,
            join_on_time_dimension_spec=join_spec,
        )

        output_node: DataflowPlanNode = JoinToTimeSpineNode.create(
            metric_source_node=metric_source_node,
            time_spine_node=time_spine_node,
            requested_agg_time_dimension_specs=queried_agg_time_dimension_specs,
            join_on_time_dimension_spec=join_spec,
            standard_offset_window=metric_spec.standard_offset_window,
            offset_to_grain=metric_spec.offset_to_grain,
            join_type=SqlJoinType.INNER,
        )
        # The `JoinToTimeSpineNode` required base grains for `queried_agg_time_dimension_specs` to be present in
        # the output of `metric_source_node` to do the join. Because the `JoinToTimeSpineNode` passes those to the
        # output, they need to be removed if they were not in the query.
        # Some additional work is needed to consolidate handling of time offset query flow.
        base_grains_for_queried_agg_time_dimension_specs = set(
            spec.with_base_grain() for spec in queried_agg_time_dimension_specs
        )
        specs_added_to_output = base_grains_for_queried_agg_time_dimension_specs.difference(
            queried_agg_time_dimension_specs
        )
        if specs_added_to_output:
            output_node = SelectorNode.create(
                parent_node=output_node,
                include_specs=InstanceSpecSet.create_from_specs(
                    itertools.chain(
                        [metric_spec],
                        queried_linkable_specs,
                    )
                ),
            )

        # TODO: fix bug here where filter specs are being included in when aggregating.
        if len(metric_spec.where_filter_specs) > 0 or time_range_constraint:
            where_filter_specs = metric_spec.where_filter_specs
            if len(where_filter_specs) > 0:
                output_node = WhereFilterNode.create(parent_node=output_node, filter_specs=where_filter_specs)
            if time_range_constraint:
                output_node = ConstrainTimeRangeNode.create(
                    parent_node=output_node, time_range_constraint=time_range_constraint
                )
            # SelectorNode will be needed if there are where filter specs that were not selected in the group by.
            specs_to_keep_for_aggregation = None
            specs_in_filters = set(
                linkable_spec for filter_spec in where_filter_specs for linkable_spec in filter_spec.linkable_specs
            )
            if not specs_in_filters.issubset(queried_linkable_specs):
                specs_to_keep_for_aggregation = InstanceSpecSet(metric_specs=(metric_spec,)).merge(
                    InstanceSpecSet.create_from_specs(queried_linkable_specs)
                )
            if specs_to_keep_for_aggregation:
                output_node = SelectorNode.create(parent_node=output_node, include_specs=specs_to_keep_for_aggregation)
        return output_node

    def _build_time_spine_join_node_for_before_aggregation(
        self,
        join_description: JoinToTimeSpineDescription,
        spec_properties: SimpleMetricInputSpecProperties,
        queried_agg_time_dimension_specs: Sequence[TimeDimensionSpec],
        metric_source_node: DataflowPlanNode,
        use_offset_custom_granularity_node: bool,
    ) -> DataflowPlanNode:
        """在聚合会丢失偏移粒度时，先按时间脊对齐事实行，再交给聚合前计划。"""
        assert join_description.join_type is SqlJoinType.INNER, (
            f"Expected {SqlJoinType.INNER} for joining to time spine before aggregation. Remove this if there's a "
            f"new use case."
        )

        required_time_spine_specs = (
            queried_agg_time_dimension_specs
            if use_offset_custom_granularity_node
            else TimeDimensionSpec.with_base_grains(queried_agg_time_dimension_specs)
        )
        join_spec_grain = (
            self._get_base_grain_for_custom_grain(join_description.custom_offset_window.granularity)
            if join_description.custom_offset_window
            else spec_properties.agg_time_dimension_grain
        )
        join_on_time_dimension_spec = self._determine_time_spine_join_spec(
            join_spec_grain=join_spec_grain,
            required_time_spine_specs=required_time_spine_specs,
        )

        time_spine_node = self._build_time_spine_node(
            queried_time_spine_specs=required_time_spine_specs,
            custom_offset_window=join_description.custom_offset_window,
            where_filter_specs=join_description.time_spine_filter_specs,
            join_on_time_dimension_spec=join_on_time_dimension_spec,
            use_offset_custom_granularity_node=use_offset_custom_granularity_node,
        )
        return JoinToTimeSpineNode.create(
            metric_source_node=metric_source_node,
            time_spine_node=time_spine_node,
            requested_agg_time_dimension_specs=required_time_spine_specs,
            join_on_time_dimension_spec=join_on_time_dimension_spec,
            standard_offset_window=join_description.standard_offset_window,
            offset_to_grain=join_description.offset_to_grain,
            join_type=join_description.join_type,
        )

    def _get_base_grain_for_custom_grain(self, custom_grain: str) -> TimeGranularity:
        """Return the base grain for the custom grain."""
        if custom_grain not in self._semantic_model_lookup.custom_granularities:
            raise ValueError(LazyFormat("Custom grain not found in semantic model.", custom_grain=custom_grain))
        return self._semantic_model_lookup.custom_granularities[custom_grain].base_granularity

    def _build_aggregated_simple_metric_input(
        self,
        simple_metric_recipe: SimpleMetricRecipe,
        predicate_pushdown_state: PredicatePushdownState,
        option_set: DataflowPlanOptionSet,
        source_node_recipe: Optional[SourceNodeRecipe] = None,
    ) -> DataflowPlanNode:
        """把一个简单指标的源输入构造成已按查询粒度聚合的节点。

        调用者已把指标定义、分组、过滤和时间规则整理成 SimpleMetricRecipe。
        普通简单指标由 _build_simple_metric_output_node() 消费返回值，继续创建
        ComputeMetricsNode；累计等复合指标也复用此聚合分支。此处只建数据流 DAG，
        不执行 SQL，也不产生最终 MetricSpec 列。

        source_node_recipe 可由调用者预先提供；否则按所需输入与维度搜索源和 JOIN。
        predicate_pushdown_state 决定源侧可用的过滤/时间范围；option_set 的
        optimizations 参与选源。返回节点可能包有聚合后的时间脊 JOIN 和延迟过滤。
        """
        logger.debug(
            LazyFormat(
                "Building aggregate node",
                simple_metric_recipe=simple_metric_recipe,
            )
        )

        # 累计指标需要额外读取查询起点之前的事实行；window 与 grain_to_date
        # 是两种互斥的累计范围描述，普通简单指标均为 None。
        cumulative = simple_metric_recipe.cumulative_description is not None
        cumulative_window = (
            simple_metric_recipe.cumulative_description.cumulative_window
            if simple_metric_recipe.cumulative_description is not None
            else None
        )
        cumulative_grain_to_date = (
            simple_metric_recipe.cumulative_description.cumulative_grain_to_date
            if simple_metric_recipe.cumulative_description
            else None
        )

        # 此处仍是聚合前的简单指标输入（如原表上的 expr），不是最终 MetricSpec。
        simple_metric_input = simple_metric_recipe.simple_metric_input
        simple_metric_input_spec = SimpleMetricInputSpec(
            element_name=simple_metric_input.name,
        )
        spec_properties = SimpleMetricInputSpecProperties.create_from_simple_metric_inputs((simple_metric_input,))

        queried_linkable_specs = simple_metric_recipe.queried_linkable_specs

        # 源侧扩大读取范围供累计窗口使用；查询原始范围会在下方聚合前恢复。
        cumulative_metric_adjusted_time_constraint: Optional[TimeRangeConstraint] = None
        if cumulative and predicate_pushdown_state.time_range_constraint is not None:
            logger.debug(
                LazyFormat(
                    lambda: f"Time range constraint before adjustment is {predicate_pushdown_state.time_range_constraint}"
                )
            )
            granularity: Optional[TimeGranularity] = None
            count = 0
            if cumulative_window is not None:
                granularity = error_if_not_standard_grain(
                    context="CumulativeMetric.window.granularity", input_granularity=cumulative_window.granularity
                )
                count = cumulative_window.count
            elif cumulative_grain_to_date is not None:
                count = 1
                granularity = cumulative_grain_to_date

            assert predicate_pushdown_state.time_range_constraint is not None
            cumulative_metric_adjusted_time_constraint = (
                self._time_period_adjuster.expand_time_constraint_for_cumulative_metric(
                    predicate_pushdown_state.time_range_constraint, granularity, count
                )
            )
            logger.debug(
                LazyFormat(lambda: f"Adjusted time range constraint to: {cumulative_metric_adjusted_time_constraint}")
            )

        # 除用户选择的维度外，还要带上过滤与非可加计算依赖的维度。
        required_linkable_specs = self.__get_required_linkable_specs(
            queried_linkable_specs=queried_linkable_specs,
            filter_specs=simple_metric_recipe.combined_filter_specs,
            spec_properties=spec_properties,
        )

        # recipe 已按请求粒度决定偏移发生在聚合前还是聚合后；两种位置都可能
        # 改变时间语义，因此有偏移时先不要把原始时间范围下推到事实源。
        before_aggregation_time_spine_join_description = (
            simple_metric_recipe.before_aggregation_time_spine_join_description
        )
        after_aggregation_time_spine_join_description = (
            simple_metric_recipe.after_aggregation_time_spine_join_description
        )
        uses_offset = (
            before_aggregation_time_spine_join_description
            and before_aggregation_time_spine_join_description.uses_offset
        ) or (
            after_aggregation_time_spine_join_description and after_aggregation_time_spine_join_description.uses_offset
        )

        if source_node_recipe is None:
            logger.debug(
                LazyFormat(
                    "Looking for a simple metric recipe",
                    simple_metric=simple_metric_recipe.simple_metric_input.name,
                    spec_properties=spec_properties,
                    required_linkable_specs=required_linkable_specs,
                )
            )

            # 普通查询可将时间范围推到源；累计查询推扩大后的范围；
            # 偏移查询等时间对齐完成后再限定结果，否则历史行会被提前裁掉。
            time_constraint = (
                (cumulative_metric_adjusted_time_constraint or predicate_pushdown_state.time_range_constraint)
                if not uses_offset  # Time constraints will be applied after offset
                else None
            )
            if time_constraint is None:
                simple_metric_input_ppd_state = PredicatePushdownState.without_time_range_constraint(
                    predicate_pushdown_state
                )
            else:
                simple_metric_input_ppd_state = PredicatePushdownState.with_time_range_constraint(
                    predicate_pushdown_state, time_range_constraint=time_constraint
                )

            with ExecutionTimer() as execution_timer:
                # 找能提供指标输入的源节点，并规划获取其他维度所需的关联。
                source_node_recipe = self._find_source_node_recipe(
                    FindSourceNodeRecipeInput(
                        simple_metric_input_specs=spec_properties.simple_metric_input_specs,
                        predicate_pushdown_state=simple_metric_input_ppd_state,
                        linkable_spec_set=required_linkable_specs,
                        optimizations=option_set.optimizations,
                    )
                )

            logger.debug(
                LazyFormat(
                    "Finished source node recipe search",
                    source_node_count=len(self._source_node_set.source_nodes_for_metric_queries),
                    duration=execution_timer.total_duration,
                )
            )

        logger.debug(LazyFormat("Found source node recipe", source_node_recipe=source_node_recipe))

        if source_node_recipe is None:
            raise UnableToSatisfyQueryError(
                LazyFormat(
                    "Unable to join all items in request.",
                    simple_metric_recipe=simple_metric_recipe,
                    required_linkable_specs=required_linkable_specs,
                ).evaluated_value
            )

        # queried_* 是用户请求的时间分组项；required_* 还包含过滤等隐式依赖。
        # 只取该指标的聚合时间轴，避免将其他时间维度误用于累计/偏移 JOIN。
        queried_agg_time_dimension_specs = tuple(simple_metric_recipe.queried_agg_time_dimension_specs)

        required_agg_time_dimension_specs = tuple(
            FrozenOrderedSet(required_linkable_specs.time_dimension_specs).intersection(
                self._metric_lookup.get_aggregation_time_dimension_specs(
                    metric_reference=MetricReference(simple_metric_input.name),
                )
            )
        )
        base_required_agg_time_dimension_specs = tuple(
            TimeDimensionSpec.with_base_grains(required_agg_time_dimension_specs)
        )

        # If a cumulative metric is queried with metric_time / agg_time_dimension, join over time range.
        # Otherwise, the simple-metric input will be aggregated over all time.
        # source_node_recipe.source_node 是已选中的左侧起点；join_targets 尚未执行，
        # 由下方 _build_pre_aggregation_plan() 补齐缺失维度。
        unaggregated_simple_metric_input_node: DataflowPlanNode = source_node_recipe.source_node
        if cumulative and base_required_agg_time_dimension_specs:
            unaggregated_simple_metric_input_node = JoinOverTimeRangeNode.create(
                parent_node=unaggregated_simple_metric_input_node,
                queried_agg_time_dimension_specs=base_required_agg_time_dimension_specs,
                window=cumulative_window,
                grain_to_date=cumulative_grain_to_date,
                # Note: we use the original constraint here because the JoinOverTimeRangeNode will eventually get
                # rendered with an interval that expands the join window
                time_range_constraint=(predicate_pushdown_state.time_range_constraint if not uses_offset else None),
            )

        # 若偏移所需的时间粒度会在 GROUP BY 中消失，必须先连接时间脊。
        # 特殊自定义粒度可在时间脊分支内处理，避免再次 JOIN 同一粒度。
        use_offset_custom_granularity_node = bool(
            before_aggregation_time_spine_join_description
            and before_aggregation_time_spine_join_description.custom_offset_window
            and {spec.time_granularity_name for spec in queried_agg_time_dimension_specs}
            == {before_aggregation_time_spine_join_description.custom_offset_window.granularity}
        )
        if before_aggregation_time_spine_join_description and queried_agg_time_dimension_specs:
            unaggregated_simple_metric_input_node = self._build_time_spine_join_node_for_before_aggregation(
                join_description=before_aggregation_time_spine_join_description,
                spec_properties=spec_properties,
                queried_agg_time_dimension_specs=queried_agg_time_dimension_specs,
                metric_source_node=unaggregated_simple_metric_input_node,
                use_offset_custom_granularity_node=use_offset_custom_granularity_node,
            )

        # 源搜索使用自定义粒度的基础粒度；这里只补接源节点尚未提供的自定义粒度。
        custom_granularity_specs_to_join = [
            spec
            for spec in required_linkable_specs.time_dimension_specs_with_custom_grain
            # In some circumstances, the custom grain has already been joined.
            # 某些情况下自定义粒度已关联，避免重复 JOIN。
            if (not use_offset_custom_granularity_node)
            and (spec not in source_node_recipe.all_linkable_specs_required_for_source_nodes.as_tuple)
        ]
        # Apply original time constraint if it wasn't applied to the source node recipe. For cumulative metrics, the constraint
        # may have been expanded and needs to be narrowed here. For offsets, the constraint was deferred to after the offset.
        # 源节点未应用原始时间约束时在此补上；累计指标需收窄扩大的读取范围，偏移指标则延后约束。
        # TODO - Pushdown: Encapsulate all of this window sliding bookkeeping in the pushdown params object
        # TODO：将窗口移动和时间约束下推的处理统一封装进下推参数。
        time_range_constraint_to_apply = None
        if cumulative_metric_adjusted_time_constraint or before_aggregation_time_spine_join_description:
            time_range_constraint_to_apply = predicate_pushdown_state.time_range_constraint
        # 聚合实际只需输入值和请求的分组项；过滤/非可加计算的临时列在
        # _build_pre_aggregation_plan() 中使用后会由最后一个 SelectorNode 裁掉。
        specs_to_keep_for_aggregation = InstanceSpecSet(simple_metric_input_specs=(simple_metric_input_spec,)).merge(
            InstanceSpecSet.create_from_specs(queried_linkable_specs.as_tuple)
        )
        # 以选定的事实源为起点，补齐关联维度与自定义时间粒度；应用聚合前过滤、时间约束，
        # 并在处理半可加指标后只保留指标输入和查询分组项。普通按天 bookings 查询无需额外关联。
        unaggregated_simple_metric_input_node = self._build_pre_aggregation_plan(
            source_node=unaggregated_simple_metric_input_node,
            join_targets=source_node_recipe.join_targets,
            custom_granularity_specs=custom_granularity_specs_to_join,
            where_filter_specs=simple_metric_recipe.pre_aggregation_filter_specs,
            time_range_constraint=time_range_constraint_to_apply,
            specs_to_keep_for_aggregation=specs_to_keep_for_aggregation,
            spec_properties=spec_properties,
            queried_linkable_specs_for_semi_additive_join=queried_linkable_specs,
        )

        # 上面 _build_pre_aggregation_plan() 中的两层 SelectorNode 均在聚合前；
        # 这里才开始按查询粒度聚合简单指标输入。null_fill 映射随节点传给
        # 后续 ComputeMetricsNode，用于生成最终指标列时处理空值。
        # 例如 bookings 按 metric_time__day 查询时，对每天的输入值 1 求 SUM。
        aggregate_node: DataflowPlanNode = AggregateSimpleMetricInputsNode.create(
            parent_node=unaggregated_simple_metric_input_node,
            null_fill_value_mapping=NullFillValueMapping.create_from_simple_metric_recipe(simple_metric_recipe),
        )

        # 查询粒度足以支持偏移时可先聚合再 JOIN；join_to_timespine 配置也可在此
        # 用 LEFT OUTER 补出事实表缺少的日期；普通按天 bookings 查询不进入此分支。
        if after_aggregation_time_spine_join_description and queried_agg_time_dimension_specs:
            aggregate_node = self._build_time_spine_join_node_for_after_aggregation(
                join_description=after_aggregation_time_spine_join_description,
                source_node=aggregate_node,
                queried_agg_time_dimension_specs=queried_agg_time_dimension_specs,
                time_range_constraint=predicate_pushdown_state.time_range_constraint,
            )

        # LEFT OUTER 时间脊可能补出新行，含普通分组项的条件需在补行后重新判断；
        # 偏移 INNER JOIN 分支目前也会重用 recipe 中的延迟条件；本测试没有延迟条件。
        if simple_metric_recipe.deferred_filter_specs:
            aggregate_node = WhereFilterNode.create(
                parent_node=aggregate_node,
                filter_specs=simple_metric_recipe.deferred_filter_specs,
                always_apply=True,
            )

        # 返回这条简单指标输入分支的末端节点，供后续指标计算继续使用。
        return aggregate_node

    def _build_pre_aggregation_plan(
        self,
        source_node: DataflowPlanNode,
        specs_to_keep_for_aggregation: InstanceSpecSet,
        join_targets: Sequence[JoinDescription] = (),
        custom_granularity_specs: Sequence[TimeDimensionSpec] = (),
        where_filter_specs: Sequence[WhereFilterSpec] = (),
        time_range_constraint: Optional[TimeRangeConstraint] = None,
        spec_properties: Optional[SimpleMetricInputSpecProperties] = None,
        queried_linkable_specs_for_semi_additive_join: Optional[LinkableSpecSet] = None,
        distinct: bool = False,
    ) -> DataflowPlanNode:
        """Adds standard pre-aggegation steps after building source node and before aggregation.

        按顺序添加维度关联、列选择、WHERE 与时间范围约束；返回聚合节点的输入分支。
        两轮 SelectorNode 都位于聚合之前：第一轮保留过滤和非可加计算所需的
        临时列，完成这些步骤后第二轮只留下指标输入与查询分组项。
        例如按天统计 bookings 且按未分组的维度过滤：第一轮要保留该维度供
        WHERE 使用，第二轮要删除它，避免它进入聚合的 GROUP BY。

        Args:
            source_node: 已选定的事实源或前置时间脊节点，作为本段计划的起点。
            specs_to_keep_for_aggregation: 最终留给聚合的指标输入和查询分组项。
            join_targets: 为补齐所需维度而关联的其他语义模型。
            custom_granularity_specs: 需要连接的自定义时间粒度。
            where_filter_specs: 在聚合前应用的 WHERE 条件。
            time_range_constraint: 尚需在此应用的原始时间范围约束。
            spec_properties: 指标输入的属性，包括半可加指标的非可加时间维度。
            queried_linkable_specs_for_semi_additive_join: 半可加 JOIN 使用的查询分组项。
            distinct: 最后选列时是否去重。
        """
        output_node = source_node
        non_additive_dimension_spec = spec_properties.non_additive_dimension_spec if spec_properties else None

        if join_targets:
            # 此处才把选源 recipe 中的关联方案接到左侧来源上；parent_nodes 描述数据输入关系。
            output_node = JoinOnEntitiesNode.create(left_node=output_node, join_targets=join_targets)

        for custom_granularity_spec in custom_granularity_specs:
            output_node = JoinToCustomGranularityNode.create(
                parent_node=output_node, time_dimension_spec=custom_granularity_spec
            )

        # Filter to specs needed for the rest of the query. This is needed to remove the potential for column name
        # conflicts for elements not needed in the query.
        # 仅保留后续步骤需要的列，避免无关列与关联结果发生列名冲突。
        specs_to_keep_before_constraints = self._get_specs_to_keep_before_constraints(
            output_node=output_node,
            specs_to_keep_for_aggregation=specs_to_keep_for_aggregation,
            where_filter_specs=where_filter_specs,
            time_range_constraint=time_range_constraint,
            spec_properties=spec_properties,
            non_additive_dimension_spec=non_additive_dimension_spec,
        )
        # 第一层选列：过滤或半可加 JOIN 尚未执行，须暂时保留它们引用的列；
        # 例如未分组的过滤维度不能在 WHERE 执行前删除。case2 无这些临时列，
        # 因此与下面的聚合前最终选列保留相同的 Spec。
        output_node = SelectorNode.create(parent_node=output_node, include_specs=specs_to_keep_before_constraints)

        if len(where_filter_specs) > 0:
            output_node = WhereFilterNode.create(parent_node=output_node, filter_specs=where_filter_specs)

        if time_range_constraint:
            output_node = ConstrainTimeRangeNode.create(
                parent_node=output_node, time_range_constraint=time_range_constraint
            )

        # 库存等半可加输入需先按窗口分组挑出指定时间的记录，再执行外层聚合。
        if spec_properties and non_additive_dimension_spec:
            if queried_linkable_specs_for_semi_additive_join is None:
                raise ValueError(
                    "`queried_linkable_specs_for_semi_additive_join` must be provided in when building pre-aggregation plan "
                    "if `non_additive_dimension_spec` is present."
                )
            output_node = self._build_semi_additive_join_node(
                spec_properties=spec_properties,
                queried_linkable_specs=queried_linkable_specs_for_semi_additive_join,
                parent_node=output_node,
            )

        # 第二层仍在聚合前：过滤等步骤结束后删除未分组的过滤维度等临时列，
        # 只把指标输入和查询分组项交给 AggregateSimpleMetricInputsNode，
        # 避免临时列进入 GROUP BY；默认不去重。
        output_node = SelectorNode.create(
            parent_node=output_node, include_specs=specs_to_keep_for_aggregation, distinct=distinct
        )

        return output_node

    def _get_specs_to_keep_before_constraints(
        self,
        output_node: DataflowPlanNode,
        specs_to_keep_for_aggregation: InstanceSpecSet,
        where_filter_specs: Sequence[WhereFilterSpec],
        time_range_constraint: Optional[TimeRangeConstraint],
        spec_properties: Optional[SimpleMetricInputSpecProperties],
        non_additive_dimension_spec: Optional[NonAdditiveDimensionSpec],
    ) -> InstanceSpecSet:
        """汇总第一轮选列所需项：指标输入、查询分组项及后续步骤的临时列。

        此处主要合并 Spec，不逐个验证它们是否存在于父节点的 InstanceSet；
        只有时间范围约束需要从当前节点的输出数据集中取得实际的 metric_time Spec。
        SelectorNode 处理 include_specs 时才会检查所有 Spec 是否可由父节点提供。
        """
        specs_to_keep_before_constraints = specs_to_keep_for_aggregation
        # Include specs needed for where constraints.
        # WHERE 条件引用的列即使不在查询分组中，也必须保留到过滤执行完。
        for where_filter_spec in where_filter_specs:
            specs_to_keep_before_constraints = specs_to_keep_before_constraints.merge(
                where_filter_spec.instance_spec_set
            )
        # Include specs needed for time constraints.
        # 时间约束使用当前节点实际输出的 metric_time Spec，而不是凭名称构造。
        if time_range_constraint:
            time_constraint_spec = self._node_data_set_resolver.get_output_data_set(
                output_node
            ).metric_time_instance_for_time_constraint.spec
            specs_to_keep_before_constraints = specs_to_keep_before_constraints.merge(
                InstanceSpecSet.create_from_specs((time_constraint_spec,))
            )
        # Include specs needed for the semi-additive join.
        # 半可加 JOIN 还需要窗口分组实体和非可加时间维度，聚合前再裁掉这些临时列。
        if spec_properties and non_additive_dimension_spec:
            semi_additive_join_specs: Tuple[InstanceSpec, ...] = tuple(
                EntitySpec.create_from_reference(entity_reference)
                for entity_reference in non_additive_dimension_spec.window_grouping_references
            )
            semi_additive_join_specs += (non_additive_dimension_spec.name_as_time_dimension_spec(spec_properties),)
            specs_to_keep_before_constraints = specs_to_keep_before_constraints.merge(
                InstanceSpecSet.create_from_specs(semi_additive_join_specs)
            )
        return specs_to_keep_before_constraints.dedupe()

    def _build_semi_additive_join_node(
        self,
        spec_properties: SimpleMetricInputSpecProperties,
        queried_linkable_specs: LinkableSpecSet,
        parent_node: DataflowPlanNode,
    ) -> SemiAdditiveJoinNode:
        """按非可加时间维度及窗口分组，构造挑选期初/期末记录的 JOIN 节点。"""
        non_additive_dimension_spec = spec_properties.non_additive_dimension_spec
        assert (
            non_additive_dimension_spec
        ), "_build_semi_additive_join_node() should only be called if there is a non_additive_dimension_spec."
        # Apply semi additive join on the node
        agg_time_dimension = spec_properties.agg_time_dimension
        queried_time_dimension_spec: Optional[TimeDimensionSpec] = self._find_non_additive_dimension_in_linkable_specs(
            agg_time_dimension=agg_time_dimension,
            linkable_specs=queried_linkable_specs.as_tuple,
            non_additive_dimension_spec=non_additive_dimension_spec,
        )
        time_dimension_spec = non_additive_dimension_spec.name_as_time_dimension_spec(spec_properties)
        window_groupings = non_additive_dimension_spec.window_grouping_references
        return SemiAdditiveJoinNode.create(
            parent_node=parent_node,
            entity_references=window_groupings,
            time_dimension_spec=time_dimension_spec,
            agg_by_function=non_additive_dimension_spec.window_choice,
            queried_time_dimension_spec=queried_time_dimension_spec,
        )

    def _choose_time_spine_sources(
        self, required_time_spine_specs: Sequence[TimeDimensionSpec]
    ) -> Tuple[TimeSpineSource, ...]:
        """Choose the time spine source that can satisfy the required time spine specs."""
        return TimeSpineSource.choose_time_spine_sources(
            required_time_spine_specs=required_time_spine_specs,
            time_spine_sources=self._source_node_builder.time_spine_sources,
        )

    def _choose_time_spine_metric_time_nodes(
        self, required_time_spine_specs: Sequence[TimeDimensionSpec]
    ) -> Tuple[MetricTimeDimensionTransformNode, ...]:
        """Return the MetricTimeDimensionTransform time spine node needed to satisfy the specs."""
        time_spine_sources = self._choose_time_spine_sources(required_time_spine_specs)
        return tuple(
            self._source_node_set.time_spine_metric_time_nodes[time_spine_source.base_granularity]
            for time_spine_source in time_spine_sources
        )

    def _choose_time_spine_read_node(self, time_spine_source: TimeSpineSource) -> ReadSqlSourceNode:
        """Return the MetricTimeDimensionTransform time spine node needed to satisfy the specs."""
        return self._source_node_set.time_spine_read_nodes[time_spine_source.base_granularity]

    def _build_time_spine_node(
        self,
        queried_time_spine_specs: Sequence[TimeDimensionSpec],
        join_on_time_dimension_spec: TimeDimensionSpec,
        where_filter_specs: Sequence[WhereFilterSpec] = (),
        time_range_constraint: Optional[TimeRangeConstraint] = None,
        custom_offset_window: Optional[TimeWindow] = None,
        use_offset_custom_granularity_node: bool = False,
    ) -> DataflowPlanNode:
        """Return the time spine node needed to satisfy the specs."""
        required_specs = tuple(queried_time_spine_specs)
        if join_on_time_dimension_spec not in required_specs:
            required_specs = (join_on_time_dimension_spec,) + required_specs

        specs_to_keep_for_aggregation = required_specs  # Filter to specs should not include where filter specs

        for filter_spec in where_filter_specs:
            for time_dimension_spec in filter_spec.linkable_spec_set.time_dimension_specs:
                if time_dimension_spec not in required_specs:
                    required_specs += (time_dimension_spec,)

        should_dedupe = False
        custom_grain_specs_to_join: Tuple[TimeDimensionSpec, ...] = ()
        if custom_offset_window:
            time_spine_node = self.build_custom_offset_time_spine_node(
                offset_window=custom_offset_window,
                required_time_spine_specs=required_specs,
                use_offset_custom_granularity_node=use_offset_custom_granularity_node,
            )
            specs_to_keep_for_aggregation = self._node_data_set_resolver.get_output_data_set(
                time_spine_node
            ).instance_set.spec_set.time_dimension_specs
        else:
            time_spine_sources = self._choose_time_spine_sources(required_specs)
            smallest_time_spine_source = time_spine_sources[0]  # these are already sorted by base grain
            read_node = self._choose_time_spine_read_node(smallest_time_spine_source)

            # If any custom grains cannot be satisfied by the time spine read node, they will need to be joined later.
            updated_required_specs: Tuple[TimeDimensionSpec, ...] = ()
            for spec in required_specs:
                if (
                    spec.has_custom_grain
                    and spec.time_granularity_name not in smallest_time_spine_source.custom_grain_names
                ):
                    custom_grain_specs_to_join += (spec,)
                    updated_required_specs += (spec.with_base_grain(),)
                else:
                    updated_required_specs += (spec,)

            # Change the column aliases to match the specs that were requested in the query.
            time_spine_data_set = self._node_data_set_resolver.get_output_data_set(read_node)
            time_spine_node = AliasSpecsNode.create(
                parent_node=read_node,
                change_specs=tuple(
                    SpecToAlias(
                        input_spec=time_spine_data_set.instance_from_time_dimension_grain_and_date_part(
                            time_granularity_name=required_spec.time_granularity_name, date_part=required_spec.date_part
                        ).spec,
                        output_spec=required_spec,
                    )
                    for required_spec in updated_required_specs
                ),
            )
            # If the base grain of the time spine isn't selected, it will have duplicate rows that need deduping.
            should_dedupe = ExpandedTimeGranularity.from_time_granularity(
                smallest_time_spine_source.base_granularity
            ) not in {spec.time_granularity for spec in specs_to_keep_for_aggregation}

        return self._build_pre_aggregation_plan(
            source_node=time_spine_node,
            specs_to_keep_for_aggregation=InstanceSpecSet(time_dimension_specs=specs_to_keep_for_aggregation),
            time_range_constraint=time_range_constraint,
            where_filter_specs=where_filter_specs,
            custom_granularity_specs=custom_grain_specs_to_join,
            distinct=should_dedupe,
        )

    def _get_time_spine_read_node_for_custom_grain(self, custom_grain: str) -> ReadSqlSourceNode:
        """Return the read node for the custom grain."""
        time_spine_sources = self._choose_time_spine_sources(
            (DataSet.metric_time_dimension_spec(self._semantic_model_lookup.custom_granularities[custom_grain]),)
        )
        time_spine_source = time_spine_sources[0]
        return self._choose_time_spine_read_node(time_spine_source)

    def build_custom_offset_time_spine_node(
        self,
        offset_window: TimeWindow,
        required_time_spine_specs: Tuple[TimeDimensionSpec, ...],
        use_offset_custom_granularity_node: bool,
    ) -> DataflowPlanNode:
        """Builds an OffsetByCustomGranularityNode used for custom offset windows."""
        time_spine_read_node = self._get_time_spine_read_node_for_custom_grain(offset_window.granularity)
        if use_offset_custom_granularity_node:
            return OffsetCustomGranularityNode.create(
                time_spine_node=time_spine_read_node,
                offset_window=offset_window,
                required_time_spine_specs=required_time_spine_specs,
            )

        return OffsetBaseGrainByCustomGrainNode.create(
            time_spine_node=time_spine_read_node,
            offset_window=offset_window,
            required_time_spine_specs=required_time_spine_specs,
        )

    def _sort_by_base_granularity(self, time_dimension_specs: Iterable[TimeDimensionSpec]) -> List[TimeDimensionSpec]:
        """Sort the time dimensions by their base granularity.

        Specs with date part will come after specs without it. Standard grains will come before custom.
        """
        return sorted(
            time_dimension_specs,
            key=lambda spec: (
                spec.date_part is not None,
                spec.has_custom_grain,
                spec.base_granularity_sort_key,
            ),
        )

    def _determine_time_spine_join_spec(
        self, join_spec_grain: TimeGranularity, required_time_spine_specs: Sequence[TimeDimensionSpec]
    ) -> TimeDimensionSpec:
        """Determine the spec to join on for a time spine join.

        Defaults to metric_time if it is included in the request, else the agg_time_dimension.
        """
        expanded_grain = ExpandedTimeGranularity.from_time_granularity(join_spec_grain)
        join_on_time_dimension_spec = DataSet.metric_time_dimension_spec(time_granularity=expanded_grain)
        if not LinkableSpecSet(time_dimension_specs=tuple(required_time_spine_specs)).contains_metric_time:
            sample_agg_time_dimension_spec = required_time_spine_specs[0]
            join_on_time_dimension_spec = sample_agg_time_dimension_spec.with_grain(time_granularity=expanded_grain)
        return join_on_time_dimension_spec

    class _EvaluationNodeToDataflowNodeConverter(MetricQueryNodeVisitor[DataflowPlanNode]):
        """把指标求值 DAG 的各类节点转换为对应的数据流分支。"""

        def __init__(
            self,
            dataflow_plan_builder: DataflowPlanBuilder,
            filter_spec_factory: WhereFilterSpecFactory,
            input_dataflow_plan_nodes: Iterable[DataflowPlanNode],
            option_set: DataflowPlanOptionSet,
            simple_metric_node_cache: ResultCache[BuildAnyMetricOutputNodeInput, DataflowPlanNode],
        ) -> None:
            # 交还给 Builder 处理选源、维度 JOIN、聚合与指标表达式；Visitor 负责按求值节点类型分派。
            self._dataflow_plan_builder = dataflow_plan_builder
            # 把查询/指标定义里的 WHERE 语义项解析为可用于源选择和数据流过滤的 Spec。
            self._filter_spec_factory = filter_spec_factory
            # 控制此分支的构建与优化策略；其中 optimizations 也进入缓存键，防止跨配置复用。
            self._option_set = option_set
            # DFS 已转换好的依赖分支；派生指标消费其中的输入指标，顶层节点据此汇总最终结果。
            self._input_dataflow_plan_nodes = tuple(input_dataflow_plan_nodes)
            # 同一查询中重复要求“同一指标 + 相同粒度/过滤”的分支时复用节点，避免重复建图。
            self._simple_metric_node_cache = simple_metric_node_cache

        @override
        def visit_simple_metrics_query_node(self, node: SimpleMetricsQueryNode) -> DataflowPlanNode:
            """为节点内每个简单指标构建分支，并将多个结果合为一个数据流输出。"""
            simple_metric_nodes: list[DataflowPlanNode] = []

            # 节点可承载多个兼容的简单指标；默认 DFS 创建的 order_lines 节点这里只循环一次。
            for simple_metric_spec in node.output_metric_specs:
                # output_metric_specs 是此求值节点承诺提供的指标；这里拆成单指标分支，
                # 使每个分支都可独立选源/应用指标过滤，也让缓存按真实计算上下文复用。
                build_node_input = BuildAnyMetricOutputNodeInput(
                    metric_query_descriptor=MetricQueryDescriptor.create(
                        computed_metric_specs=(simple_metric_spec,),
                        passthrough_metric_specs=(),
                        group_by_item_specs=node.query_properties.group_by_item_specs,
                        predicate_pushdown_state=node.query_properties.predicate_pushdown_state,
                    ),
                    optimizations=self._option_set.optimizations,
                )

                cache_entry = self._simple_metric_node_cache.get(build_node_input)
                if cache_entry is not None:
                    simple_metric_node = cache_entry.value
                else:
                    # Python 先求 value 参数：完成分支构建后才写入缓存，缓存内容不是查询执行结果。
                    simple_metric_node = self._simple_metric_node_cache.set_and_get(
                        key=build_node_input,
                        value=self._dataflow_plan_builder._build_simple_metric_output_node(
                            metric_spec=simple_metric_spec,
                            queried_linkable_specs=node.query_properties.group_by_item_spec_set,
                            filter_spec_factory=self._filter_spec_factory,
                            predicate_pushdown_state=node.query_properties.predicate_pushdown_state,
                            option_set=self._option_set,
                        ),
                    )
                simple_metric_nodes.append(simple_metric_node)

            # 多指标先保留各自聚合结果。Combine 记录“需要对齐输出”的意图；
            # 优化器可先合并同源扫描，仍保留 Combine 时 SQL 转换器才按分组键决定 JOIN。
            if len(simple_metric_nodes) == 1:
                return simple_metric_nodes[0]

            return CombineAggregatedOutputsNode.create(simple_metric_nodes)

        @override
        def visit_cumulative_metric_query_node(self, node: CumulativeMetricQueryNode) -> DataflowPlanNode:
            return self._dataflow_plan_builder._build_cumulative_metric_output_node(
                metric_spec=node.metric_spec,
                queried_linkable_specs=node.query_properties.group_by_item_spec_set,
                filter_spec_factory=self._filter_spec_factory,
                predicate_pushdown_state=node.query_properties.predicate_pushdown_state,
                option_set=self._option_set,
            )

        @override
        def visit_conversion_metric_query_node(self, node: ConversionMetricQueryNode) -> DataflowPlanNode:
            return self._dataflow_plan_builder._build_conversion_metric_output_node(
                metric_spec=node.metric_spec,
                queried_linkable_specs=node.query_properties.group_by_item_spec_set,
                filter_spec_factory=self._filter_spec_factory,
                predicate_pushdown_state=node.query_properties.predicate_pushdown_state,
                option_set=self._option_set,
            )

        @override
        def visit_derived_metrics_query_node(self, node: DerivedMetricsQueryNode) -> DataflowPlanNode:
            # ratio 与 derived 共用此分派；消费已转换的依赖分支，而不在此重新搜索其事实来源。
            derived_metric_nodes = []
            for computed_metric_spec in node.computed_metric_specs:
                result_for_one_computed_spec = self._dataflow_plan_builder._build_derived_metric_output_node(
                    metric_spec=computed_metric_spec,
                    passthrough_metric_specs=node.passthrough_metric_specs,
                    queried_linkable_specs=node.query_properties.group_by_item_spec_set,
                    predicate_pushdown_state=node.query_properties.predicate_pushdown_state,
                    option_set=self._option_set,
                    input_dataflow_plan_nodes=self._input_dataflow_plan_nodes,
                )
                derived_metric_nodes.append(result_for_one_computed_spec)

            derived_metric_node_count = len(derived_metric_nodes)
            if derived_metric_node_count == 0:
                raise MetricFlowInternalError(
                    LazyFormat(
                        "No derived metric nodes generated",
                        node=node,
                    )
                )
            elif derived_metric_node_count == 1:
                return derived_metric_nodes[0]
            else:
                return CombineAggregatedOutputsNode.create(derived_metric_nodes)

        @override
        def visit_top_level_query_node(self, node: TopLevelQueryNode) -> DataflowPlanNode:
            # 顶层只组织请求指标的输出，不重新计算指标；一个输入直接透传，多个输入声明组合操作。
            # Combine 的 JOIN 类型和键由 SQL 转换器依据各父分支输出决定，节点本身不保存 SQL 条件。
            input_dataflow_plan_node_count = len(self._input_dataflow_plan_nodes)
            if input_dataflow_plan_node_count == 0:
                raise MetricFlowInternalError(
                    LazyFormat(
                        "A top level query node requires input dataflow plan nodes",
                        node=node,
                    )
                )
            elif input_dataflow_plan_node_count == 1:
                return self._input_dataflow_plan_nodes[0]
            else:
                return CombineAggregatedOutputsNode.create(
                    self._input_dataflow_plan_nodes,
                )
