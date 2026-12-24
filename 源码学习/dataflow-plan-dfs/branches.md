# 一次 `accept` 会建出多少个数据流节点？

[回到第二次 DFS](./README.md) · [逐轮看转换](./index.html#1) · [查看单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) · [打开 Visitor 源码](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2652)

在第 1 轮，订单明细数没有上游**指标**，传入 Visitor 的列表为 `[]`。但返回的 `cm_0` 往上能找到读表、时间转换、关联、筛选、聚合等一整条分支。到第 3 轮，两个指标输入又只对应 `cm_2` 的一个直接父节点。要解释这个差异，先看谁负责走图，谁负责造节点。

## 1. 从 `accept` 跟到具体方法

[外层循环](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L456) 每遇到一个尚未转换的求值节点，就创建一个 `_EvaluationNodeToDataflowNodeConverter`。它带着 Builder、过滤工厂、本轮的输入分支、选项和共用的简单指标缓存。[构造器](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2655) 把分支列表固定成元组，保留同一批节点引用。

例如第 3 轮，`current_query_node` 的实际类型是 `DerivedMetricsQueryNode`。沿 [它的 `accept`](../../metricflow/metric_evaluation/plan/me_nodes.py#L450) 单步进入，只需执行这一行。

```python
return visitor.visit_derived_metrics_query_node(self)
```

这里的 `self` 是 R 的求值节点，`visitor` 是转换器。进入 `visit_derived_metrics_query_node` 后，方法里的 `self` 变成转换器，形参 `node` 才是 R。所需输入已经是 `self._input_dataflow_plan_nodes == (cm_0, cm_1)`。

| 求值节点 | 转换器调用的方法 | 本例经过的轮次 | 每次返回 |
| --- | --- | --- | --- |
| [`SimpleMetricsQueryNode`](../../metricflow/metric_evaluation/plan/me_nodes.py#L208) | [`visit_simple_metrics_query_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2675) | 1、2、8、9、12 | 一个 `ComputeMetricsNode`，其上游包含选源和聚合 |
| [`DerivedMetricsQueryNode`](../../metricflow/metric_evaluation/plan/me_nodes.py#L450) | [`visit_derived_metrics_query_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2738) | 3、4 | 一个 `ComputeMetricsNode`，根据输入个数决定是否先组合 |
| [`TopLevelQueryNode`](../../metricflow/metric_evaluation/plan/me_nodes.py#L548) | [`visit_top_level_query_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2766) | 13 | 一个 `CombineAggregatedOutputsNode`，引用七个分支末端 |

还有累计和转化指标的 [专用分派](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2718)，本例没走这两条路径。下面所有数据流箭头都从输入指向使用者，反向看即可沿 `parent_nodes` 寻找上游。

## 2. L 和 U 没有输入指标，为什么还要建分支？

[第 1 轮](./index.html#1) 计算 L（`order_lines`），[第 2 轮](./index.html#2) 计算 U（`user_signups`）。两个指标都是 `SUM(1)`，共同的分组为 `user__region`、`user__vip_flag`、`metric_time__day`。订单表缺少两个用户维度，注册表自己就有它们。

```mermaid
flowchart TD
    O["order_detail<br/>ordered_at → metric_time"] --> OT["ctr_0 · 限制订单日期"]
    U["user<br/>created_at → metric_time"] --> D["pfe_0 · 取 user、region、vip_flag"]
    U --> UT["ctr_1 · 限制注册日期"]
    OT --> J["jso_0 · 按 user 关联"]
    D --> J
    J --> W["选列 → 地区和 VIP 过滤 → 选列"]
    W --> A["am_0 · 聚合明细行"]
    A --> L["cm_0 · order_lines"]
    UT --> V["选列 → 地区和 VIP 过滤 → 选列"]
    V --> B["am_1 · 聚合注册行"]
    B --> S["cm_1 · user_signups"]
```

**先看用户模型的两个用途。** 用户模型的时间转换节点 `sma_10002` 同时服务于两条分支。L 通过 `pfe_0` 取得关联所需列，订单日期受 `ctr_0` 约束。U 经过 `ctr_1`，按注册日期筛选。若误把 `ctr_1` 也放进订单右侧的用户维度分支，就会把“本周下单”额外限制为“本周注册的人下单”。

### 从 `MetricSpec` 到 `cm_0`

1. [`_build_simple_metric_output_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L863) 查指标定义和 `simple_metric_name_to_input`，将本次的分组、过滤、时间规则整理成 [`SimpleMetricRecipe`](../../metricflow_semantics/specs/simple_metric_input_spec.py#L49)。L 和 U 的 `pre_aggregation_filter_specs` 各有两项，`deferred_filter_specs` 都为空。
2. [`_build_aggregated_simple_metric_input`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2104) 创建 `SimpleMetricInputSpec`。这是供聚合的输入规格。查询所需维度和过滤引用的维度经过 [合并与去重](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1856)，本例仍为三项。随后 [搜索源和关联方案](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2192)，得到 [`SourceNodeRecipe`](../../metricflow/dataflow/builder/source_node_recipe.py#L14)。日期范围已被 [应用在左侧候选源](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1298)。
3. [`_build_pre_aggregation_plan`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2368) 把需要的实体关联接上，选列、过滤、再选列。第一层选列保留过滤所需的临时列，第二层只保留聚合输入和分组。这里两条过滤都引用本来就要输出的分组，所以 `pfe_1` 和 `pfe_2` 最终保留相同的四项。
4. [`AggregateSimpleMetricInputsNode.create`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2307) 建 `am_0`，负责按分组聚合。随后 [`build_computed_metrics_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1506) 建 `cm_0`，将聚合输入映射成指标输出，记录 `aggregated_to_elements`。字典只保存 `smp_0 → cm_0`，上游由 `cm_0.parent_nodes` 递归可达。

这些编号来自本次优化前的图。`rss` 是读取源，`sma` 是指标时间转换，`ctr` 是时间范围限制，`pfe` 是选列，`wcc` 是 WHERE 过滤。

```text
订单主支   rss_10001 → sma_10001 → ctr_0 ─┐
用户维度   rss_10004 → sma_10002 → pfe_0 ─┴→ jso_0 → pfe_1 → wcc_0 → pfe_2 → am_0 → cm_0
注册主支   rss_10004 → sma_10002 → ctr_1 ──────────→ pfe_3 → wcc_1 → pfe_4 → am_1 → cm_1
```

[第 8 轮](./index.html#8) 的收入 G 和 [第 9 轮](./index.html#9) 的销量 Q 走与 L 相同的步骤，原始输入改为 `line_amount` 和 `quantity`，结果分别是 `cm_4`、`cm_5`。第二次 DFS 到这里仍保留三个独立末端。

> **调试提示。** 在 [第 2239 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2239) 查看 `source_node_recipe.source_node.node_id.id_str` 和 `len(source_node_recipe.join_linkable_instances_recipes)`。L 是 `ctr_0, 1`，U 是 `ctr_1, 0`。[`join_targets` 属性](../../metricflow/dataflow/builder/source_node_recipe.py#L31) 会在读取时生成关联描述，其中 [`SelectorNode.create`](../../metricflow/dataflow/builder/node_evaluator.py#L133) 会新分配编号。反复求值这个属性，可能使后续 `pfe_*` 编号变化。

### 两层复用分别挡住了什么工作？

| 检查点 | 键和值 | 本次实测 |
| --- | --- | --- |
| [第 437 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L437) 的 `query_node_to_dataflow_node` | 求值节点 → 已转换的分支末端 | 检查 13 次，5 次命中。命中后跳过本轮全部转换 |
| [第 2693 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2693) 的 `simple_metric_node_cache` | [`BuildAnyMetricOutputNodeInput`](../../metricflow/dataflow/builder/builder_cache.py#L74) → 单指标分支 | 5 个不同简单指标各查一次，0 次命中，写入 5 项 |

第二层键里有 [`MetricQueryDescriptor`](../../metricflow/dataflow/builder/builder_cache.py#L129) 和优化选项。描述符包含本次计算的指标规格、透传规格、分组和下推状态，指标规格还带过滤。第 5、10 轮再遇到 L 时，第一层就返回循环开头，根本不会再走到第二层。两层都缓存计划节点，不缓存数据库行。

## 3. R 和 I 走同一个 Visitor 方法，为什么只有 R 多一层组合？

[R 的指标定义](../../custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml) 用明细数除以注册数，[I 的定义](../../custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml) 将比率乘以 100。第 3、4 轮都进入 [`_build_derived_metric_output_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L907)。下面摘出影响本例的两步。

```python
input_node = (
    input_dataflow_plan_nodes[0]
    if len(input_dataflow_plan_nodes) == 1
    else CombineAggregatedOutputsNode.create(input_dataflow_plan_nodes)
)
output_node: DataflowPlanNode = ComputeMetricsNode.create(
    parent_node=input_node,
    computed_metric_specs=[metric_spec],
    passthrough_metric_specs=tuple(passthrough_metric_specs),
    output_group_by_metric_instances=option_set.output_group_by_metric_instances,
    aggregated_to_elements=set(queried_linkable_specs.as_tuple),
)
```

- [R 的两路输入](./index.html#3) 已经各自聚合。`cao_0` 把 `cm_0` 与 `cm_1` 接到同一粒度上，`cm_2` 才能声明计算 `orders_per_signup`。此时 `cao_0` 还没有生成 SQL。
- [I 的单路输入](./index.html#4) `cm_2` 已经提供了比率，直接成为 `cm_3` 的父节点。I 声明计算 `signup_index`，不需要再组合。
- 两个派生节点都没有时间偏移，`passthrough_metric_specs` 都为空。顶层能显示比率是因为 T 直接引用 `cm_2`，无需 I 把比率再透传一次。

[`ComputeMetricsNode`](../../metricflow/dataflow/nodes/compute_metrics.py#L43) 要求恰好一个父节点，[`CombineAggregatedOutputsNode`](../../metricflow/dataflow/nodes/combine_aggregated_outputs.py#L23) 要求至少两个。这也解释了为什么 R 不能把两份聚合结果直接塞进 `ComputeMetricsNode.parent_nodes`。

**容易漏算的节点。** `query_node_to_dataflow_node[drv_0]` 存的是 `cm_2`。`cao_0` 是为了计算 R 在分支内部加的节点，它没有单独的求值节点作为键。字典长度只能告诉我们有多少个求值节点完成了转换。

## 4. C 同样是叶子，为什么 `cm_6` 紧挨着过滤节点？

[第 12 轮](./index.html#12) 处理 [`calendar_order_lines`](../../custom_tests/rendered_query_1/yaml/metrics/calendar_order_lines.yaml)。它和 L 都统计明细行，但配置了 `join_to_timespine: true` 和 `fill_nulls_with: 0`，这次还按 `metric_time__day` 分组。

```mermaid
flowchart TD
    A["订单与用户关联"] --> W["wcc_4 · 地区和 VIP 过滤"]
    W --> P["pfe_13 → am_4<br/>按天分组聚合"]
    D["mf_time_spine.ds"] --> S["改列名、选列、限制日期<br/>得到 pfe_15"]
    P --> J["jts_0 · 按 metric_time__day 对齐"]
    S --> J
    J --> T["ctr_6 · 限制结果日期"]
    T --> F["wcc_5 · 再检查地区和 VIP"]
    F --> C["cm_6 · calendar_order_lines"]
```

1. [生成 recipe](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1723) 时安排聚合后连接时间脊。地区和 VIP 都属于查询分组，符合 [延迟过滤的条件](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1771)。本次 `pre_aggregation_filter_specs` 和 `deferred_filter_specs` 各有相同的两项，L 的后者为空。
2. [创建 `am_4`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2307) 时携带 [空值映射](../../metricflow/dataflow/builder/aggregation_helper.py#L106) `{"calendar_order_lines": 0}`。随后 [构建 `jts_0`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1920)，其中 `metric_source_node=am_4`、`time_spine_node=pfe_15`、`join_type=LEFT_OUTER`。SQL 里时间脊在左侧保留日期。
3. 时间脊引入的行可能缺失分组值，所以在 `ctr_6` 后 [补上 `always_apply=True` 的过滤](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2324)。这解释了 `cm_6.parent_node` 为 `wcc_5`，普通 L 的 `cm_0.parent_node` 则是 `am_0`。

最终 SQL 能看到 `COALESCE(__calendar_order_lines, 0)`。空值映射只负责给已有结果行补值。缺失地区、VIP 的行仍可能被过滤，不能推断每个地区每天都会有一行。

## 5. 顶层组合怎样从七路变成五路？

[第 13 轮](./index.html#13) 的 `visit_top_level_query_node` 只负责组织输出。零个输入会报错，一个输入就原样返回，多个输入创建组合节点。本次创建 `cao_1`，七个父节点直接引用之前的转换结果。外层随后加上 `obl_0`、`wrd_0`。

[`SourceScanOptimizer`](../../metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L257) 从 sink 回看上游。遇到组合节点，先递归优化各父分支，再 [逐路尝试合并](../../metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L219)。合并器会 [检查上游结构与计算属性](../../metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L362)，兼容时把要计算的指标规格合到同一个节点里。保留多路输入时会重建组合节点。

| 位置 | [封装后，优化前](./index.html#14) | [优化后](./index.html#15) |
| --- | --- | --- |
| 顶层组合 | `cao_1`，7 路 | `cao_3`，5 路 |
| I 和 R | `cm_3`、`cm_2` | `cm_10`、`cm_9` |
| G、Q、直接输出的 L | `cm_4`、`cm_5`、`cm_0` | `cm_15`，一次输出这三个指标 |
| U、C | `cm_1`、`cm_6` | `cm_8`、`cm_13` |
| R 内部的对齐 | `cao_0` 的输入为 `cm_0`、`cm_1` | `cao_2` 的输入为 `cm_7`、`cm_8` |
| 排序和写出 | `obl_0 → wrd_0` | `obl_1 → wrd_1` |

本次实际先合并 G 和 Q，得到临时节点 `cm_14`，再并入顶层的 L，得到 `cm_15`。三者来自同一个订单模型，具有兼容的关联、筛选和分组。C 多了时间脊和延迟过滤，独立保留。**比率内部仍需要 L**，它从 `cm_7` 取得明细数。优化改变了分支的组织方式，七个指标仍然全部输出。

### 对照源码中的两种计数

[`DataflowPlan.node_count`](../../metricflow/dataflow/dataflow_plan.py#L117) 递归拼接全部父分支。同一个分支被引用多次时，它和它的上游会被重复计入。若想数实际有几个不同的节点对象，可以在 [Builder 第 245 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L245) 运行下面的代码。

```python
for candidate in (plan, optimized_plan):
    pending = [candidate.sink_node]
    seen = set()
    while pending:
        node = pending.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        pending.extend(node.parent_nodes)
    print(candidate.dag_id.id_str, candidate.node_count, len(seen))
```

```text
dfp_0   112   56
dfpo_0   88   48
```

这和 **13 次交出路径、8 次转换** 统计的对象不同。后两项来自求值图，56 和 48 才是本例两份完整数据流图里按对象去重的节点数。

### 最后用测试 SQL 交叉检查

[SQL 转换器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1139) 会检查要合并的各路分组规格是否一致。本例有共同分组项，因此用 `FULL OUTER JOIN` 对齐聚合输出。L 从用户模型补维度的 `LEFT OUTER JOIN` 则早已在选源时由实体关联方案确定。

[原单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294) 还会验证日期范围、地区和 VIP 筛选、比率的 `NULLIF(user_signups, 0)`、指数的 `orders_per_signup * 100`、补零以及最终排序和限行。定位问题时，可以先看求值图里有没有需要的依赖，再看 Visitor 返回的分支，最后看优化后的计划与 SQL。
