# 进入 DFS 之前，四个参数从哪里来？

[返回主讲解](./README.md) · [打开逐步图解](./index.html#0) · [查看完整单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)

打开 [`dfs_me_planner.py` 第 67 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L67)，会发现这里既没有 YAML 路径，也没有用户填写的 `where_constraints`。要看清它们去了哪里，可以分别追踪 **指标定义** 和 **本次查询**。

```mermaid
flowchart TD
    Y["4 个模型 · 7 个指标<br/>日粒度时间脊配置"] --> M["SemanticManifestLookup"]
    M --> L["ManifestObjectLookup<br/>按名字查定义"]
    M --> P["Parser + Resolver<br/>校验可用维度和筛选引用"]
    R["MetricFlowQueryRequest"] --> P
    P --> Q["MetricFlowQuerySpec"]
    Q --> B["DataflowPlanBuilder._build_query_output_node"]
    L -->|"构造规划器时注入"| D["DepthFirstSearchMetricEvaluationPlanner"]
    B -->|"build_plan 的四个实参"| D
    D --> G["MetricEvaluationPlan"]
```

## 1. 定义决定依赖关系

[`conftest.py`](../../custom_tests/rendered_query_1/conftest.py#L26) 的 `simple_semantic_manifest_lookup` 把 `yaml/` 里的 `$source_schema` 替换为 `rendered_query_1`。[加载函数](../../metricflow_semantics/test_helpers/manifest_helpers.py#L24) 解析并校验内存中的 Semantic Manifest。测试通过 `it_helpers.mf_engine.explain(...)` 生成 PostgreSQL SQL，SQLite 内存引擎只为测试客户端提供后端。这里不读业务表。

读 [`SemanticManifestLookup.__init__`](../../metricflow_semantics/model/semantic_manifest_lookup.py#L29) 时，先分清两个用途。

- **按名字取指标定义**。`ManifestObjectLookup.get_metric("orders_per_signup")` 从 [名称索引](../../metricflow_semantics/semantic_graph/lookups/manifest_object_lookup.py#L209) 取出 `Metric`，DFS 读它的 `type`、`type_params` 和 `input_metrics`。
- **检查分组和过滤是否可用**。模型、实体关系和指标组成语义图，`MetricLookup` 借助它解析指标可访问的分组项。查询解析阶段也会得到自己的 `resolution_dag`，用来解析分组、过滤等。这两张图都早于本次 DFS 新建的求值图。

[Engine 初始化](../../metricflow/engine/metricflow_engine.py#L495) 还会准备源数据集、候选源节点、Parser 和 Builder。[Builder](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L157) 保存 lookup，随后 [实例化 DFS 规划器](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L363)，把 `manifest_object_lookup`、`metric_lookup`、`column_association_resolver` 传给 [基类构造器](../../metricflow/metric_evaluation/metric_query_planner.py#L33)。因此 `self._manifest_object_lookup` 来自初始化，不占 `build_plan` 的四个参数。

### 七个名字分别意味着什么？

| 请求顺序 | 指标定义 | 类型 | 直接输入或聚合来源 |
| --- | --- | --- | --- |
| 1 · I | [`signup_index`](../../custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml) | derived | `metrics` 声明 `orders_per_signup`，表达式为 `orders_per_signup * 100` |
| 2 · R | [`orders_per_signup`](../../custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml) | ratio | 分子 `order_lines`，分母 `user_signups` |
| 3 · G | [`gross_revenue`](../../custom_tests/rendered_query_1/yaml/metrics/gross_revenue.yaml) | simple | `order_detail` 上的 `SUM(line_amount)` |
| 4 · Q | [`units_sold`](../../custom_tests/rendered_query_1/yaml/metrics/units_sold.yaml) | simple | `order_detail` 上的 `SUM(quantity)` |
| 5 · L | [`order_lines`](../../custom_tests/rendered_query_1/yaml/metrics/order_lines.yaml) | simple | `order_detail` 上的 `SUM(1)`，统计订单明细行 |
| 6 · U | [`user_signups`](../../custom_tests/rendered_query_1/yaml/metrics/user_signups.yaml) | simple | `user` 上的 `SUM(1)`，统计注册行 |
| 7 · C | [`calendar_order_lines`](../../custom_tests/rendered_query_1/yaml/metrics/calendar_order_lines.yaml) | simple | `order_detail` 上的 `SUM(1)`，另有 `join_to_timespine: true` 和 `fill_nulls_with: 0` |

[`PydanticMetric.input_metrics`](../../metricflow_semantic_interfaces/implementations/metric.py#L283) 从 `type_params.metrics` 读派生指标的直接输入，给比率返回 `(numerator, denominator)`。**DFS 不靠拆解 `expr` 字符串发现依赖**。所以从 I 出发，第一层只会看到 R。

> 读这个属性时可以跳过 [第 300 行的历史分支](../../metricflow_semantic_interfaces/implementations/metric.py#L300)。`CONVERSION` 在第 287 行的判断中已经提前返回，当前代码不会执行到第二个 `CONVERSION` 分支。本例只涉及 simple、ratio 和 derived。

[订单模型](../../custom_tests/rendered_query_1/yaml/semantic_models/order_detail.yaml) 通过外键 `user` 访问 [用户模型](../../custom_tests/rendered_query_1/yaml/semantic_models/user.yaml) 的 `region`、`vip_flag`，两端实体都映射到 `user_id`。注册分支可以直接取这两个维度。订单的 `ordered_on → ordered_at` 和注册的 `registered_on → created_at` 都能按天归到 `metric_time__day`。因此 R 表示同一地区、日期、VIP 分组下的明细行数除以注册数，不能据此推断当天注册的用户各自下了多少单。

`product` 和 `store` 虽然加载进了 manifest，这条查询没有用到。日粒度 [时间脊](../../custom_tests/rendered_query_1/yaml/project_configuration.yaml) 指向 `mf_time_spine.ds`，稍后构建 C 的数据流分支时才需要它。

## 2. 请求决定本次计算的粒度和范围

[测试第 256 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) 查询 2024-01-01 至 01-07、east 或 west 地区的 VIP 用户。以下保留了本例影响规划和输出的参数，`metric_names` 沿用上表顺序。

```python
MetricFlowQueryRequest.create(
    metric_names=metric_names,
    group_by_names=("user__region", "metric_time__day", "user__vip_flag"),
    time_constraint_start=datetime(2024, 1, 1),
    time_constraint_end=datetime(2024, 1, 7),
    where_constraints=[
        "{{ Dimension('user__region') }} IN ('east', 'west')",
        "{{ Dimension('user__vip_flag') }}",
    ],
    order_by_names=["metric_time__day", "-gross_revenue", "user__region"],
    limit=20,
    output_column_order_mode=OutputColumnOrderMode.INPUT_ORDER,
    sql_optimization_level=SqlOptimizationLevel.O5,
)
```

从 [`explain`](../../metricflow/engine/metricflow_engine.py#L718) 到 [`_create_execution_plan`](../../metricflow/engine/metricflow_engine.py#L621)，普通指标查询的关键变化如下。

| 位置 | 用本例核对结果 |
| --- | --- |
| [Parser 构造解析输入](../../metricflow_semantics/query/query_parser.py#L538) | 指标和分组字符串按命名规则变成匹配条件。两段 WHERE 模板组成 `PydanticWhereFilterIntersection`，表示两个条件同时成立。 |
| [Resolver 解析](../../metricflow_semantics/query/query_resolver.py#L545) | 校验指标共用的分组、排序及 WHERE 引用。`_build_filter_spec_lookup` 给两个 `Dimension(...)` 引用各留一条解析结果。 |
| [Resolver 返回规格](../../metricflow_semantics/query/query_resolver.py#L715) | `metric_specs` 有 7 个。`dimension_specs` 是地区和 VIP，`time_dimension_specs` 是日，`entity_specs` 为空。`user` 是维度的实体路径，没有额外请求一个用户 ID 分组。 |
| [Parser 加上时间范围](../../metricflow_semantics/query/query_parser.py#L704) | 按查询粒度调整边界，调用 `with_time_range_constraint`。本例首尾仍为 1 月 1 日和 7 日的零点，SQL 对按日截断后的时间使用 `BETWEEN`。 |
| [Engine 交给 Builder](../../metricflow/engine/metricflow_engine.py#L636) | 当前分支还会通过 `replace` 设置 `output_value_mapping_specs`。有请求指标，进入 `DataflowPlanBuilder.build_plan`，再调用 [`_build_query_output_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L209)。 |

## 3. 从 QuerySpec 组装四个实参

在 [`dataflow_plan_builder.py` 第 301–376 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L301) 停一下。本例 `bound_query_spec` 和 `me_plan_override` 均为空。原始 `query_spec.metric_specs` 的每个 `where_filter_specs` 都为空，两个条件此时仍在查询层。

**先解析过滤。** [`WhereFilterSpecFactory`](../../metricflow_semantics/specs/where_filter/where_filter_spec_factory.py#L54) 使用列名解析器、`filter_spec_resolution_lookup` 和自定义粒度名称，在 `WhereFilterLocation.for_query(...)` 的作用域渲染模板，同时记录每个条件需要哪些分组项。下表直接对应 `query_level_filter_specs` 的两个元素。

| `WhereFilterSpec.where_sql` | `linkable_specs` 的名称 |
| --- | --- |
| `user__region IN ('east', 'west')` | `user__region` |
| `user__vip_flag` | `user__vip_flag` |

**再分别传递维度过滤和日期范围。** 以下摘自 [Builder 第 334 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L334)，省略了注释。

```python
predicate_pushdown_state = PredicatePushdownState.create(
    time_range_constraint=query_spec.time_range_constraint,
    where_filter_specs=(),
    pushdown_enabled_types=frozenset({PredicateInputType.TIME_RANGE_CONSTRAINT}),
)
metric_specs = tuple(
    MetricSpec.create(
        element_name=metric_spec.element_name,
        where_filter_specs=query_level_filter_specs,
    )
    for metric_spec in query_spec.metric_specs
)
group_by_item_specs_without_aliases = query_spec.linkable_specs.without_aliases
```

| `build_plan` 形参 | 此时在调试器里能看到的值 | DFS 如何使用 |
| --- | --- | --- |
| `metric_specs` | 7 个新建的 `MetricSpec`，各带相同的两条过滤，别名和偏移均为空 | 每个规格创建一个顶层查询元素，展开子指标时继续传递过滤 |
| `group_by_item_specs` | `(user__region, user__vip_flag, metric_time__day)`，实际元素为两个 `DimensionSpec` 和一个 `TimeDimensionSpec` | 和下推状态一起组成查询属性 |
| `predicate_pushdown_state` | 日期范围 01-01 至 01-07，仅允许 `TIME_RANGE_CONSTRAINT`。待应用和已应用的普通 WHERE 集合都为空 | 说明哪些条件可以提前作用到源上。这里还没有执行过滤 |
| `filter_spec_factory` | 刚才渲染查询条件的同一个工厂 | 展开 R 和 I 时，按指标定义、输入引用各自的作用域解析附加过滤 |

因此看到 `predicate_pushdown_state.where_filter_specs == ()` 时，可以再看 `metric_specs[0].where_filter_specs`。地区和 VIP 条件都在那里。原始 `query_spec` 仍然保留查询级模板。

### 为什么分组顺序变了？为什么走 DFS？

- [`LinkableSpecSet.as_tuple`](../../metricflow_semantics/specs/linkable_spec_set.py#L75) 按类型先列普通维度，再列时间维度。`query_spec.input_spec_order.group_by_item_specs` 单独保留“地区、日、VIP”。[`InputOrderPreservingOrderer`](../../metricflow/engine/metricflow_engine.py#L696) 据此恢复最终列序。排序中的 `-gross_revenue` 表示行按收入降序，和列序无关。
- [`MetricFlowQueryRequest.create`](../../metricflow/engine/metricflow_engine.py#L230) 在没有显式指定数据流优化时使用 [默认集合](../../metricflow/dataflow/optimizer/dataflow_optimizer_factory.py#L39)，本例只有 `SOURCE_SCAN`。看 [第 356 行的分支](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L356)，决定选用另一个规划器的条件是存在 `PASSTHROUGH_METRIC_EVALUATION`。本例没有这个选项，进入 `else`。`O5` 单独交给 SQL 转换阶段。

现在可以在 [第 371 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L371) 单步进入 [`DepthFirstSearchMetricEvaluationPlanner.build_plan`](../../metricflow/metric_evaluation/dfs_me_planner.py#L52)，接着看 [主讲解的 12 次出栈](./README.md)。
