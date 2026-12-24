# 跟着 case 10 读懂 MetricFlow 的 DFS 指标求值计划

[逐步回放](./index.html#0) · [前置数据组装](./inputs.md) · [原始单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) · [核心源码](../../metricflow/metric_evaluation/dfs_me_planner.py#L52)

`test_10_explain_comprehensive_metric_query` 同时要求报表显示 `signup_index` 和 `orders_per_signup`。前者的公式是后者乘 100。**比率需要建几个节点？既然指数已经依赖比率，为什么顶层还要再连一条边？**

本例只建一个比率节点 `drv_0`。`drv_1 → drv_0` 表示计算指数需要比率，`tpl_0 → drv_0` 表示报表也要直接显示比率。两条边表达两种需求，共享同一个提供者。这就是 [`DepthFirstSearchMetricEvaluationPlanner.build_plan`](../../metricflow/metric_evaluation/dfs_me_planner.py#L52) 构建的 `MetricEvaluationPlan` 要描述的关系。

这个方法用栈实现深度优先搜索（DFS）。**先发现父指标，先建好子指标。** 顺着请求往下找，等直接输入齐了，再为父指标建节点、连边。最后用一个顶层节点把用户点名的指标接起来。

本文基于 MetricFlow 提交 `1dcd81c42`。节点编号取自单测这次运行，阅读时以指标名和依赖关系为准。用浏览器打开同目录的 `index.html` 就能离线回放，图中的字母只用于缩短栈的写法。

## 1. 先看返回的图

**箭头读作“依赖于”**。虚线是顶层要求直接输出的七项，实线是公式引入的三条直接依赖。沿箭头查找输入，真正计算时先准备箭头指向的输入。

```mermaid
flowchart LR
    T["tpl_0 · 顶层输出"]
    I["I · signup_index<br/>drv_1"]
    R["R · orders_per_signup<br/>drv_0"]
    L["L · order_lines<br/>smp_0 · 分子"]
    U["U · user_signups<br/>smp_1 · 分母"]
    G["G · gross_revenue<br/>smp_2"]
    Q["Q · units_sold<br/>smp_3"]
    C["C · calendar_order_lines<br/>smp_4"]
    T -.-> I
    T -.-> R
    T -.-> G
    T -.-> Q
    T -.-> L
    T -.-> U
    T -.-> C
    I --> R
    R --> L
    R --> U
```

一共 **8 个节点、10 条边**。5 个 `SimpleMetricsQueryNode` 绑定各自的语义模型，2 个 `DerivedMetricsQueryNode` 分别代表 ratio 和 derived，最后的 `TopLevelQueryNode` 只透传请求指标。没有 `I → L` 或 `I → U`，因为 I 只直接使用 R。三个分组项属于查询属性，不额外占三个节点。

## 2. 先把一次指标引用说完整

从 [测试](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) 到这里，有两个方法都叫 `build_plan`。对照下面的缩进就能辨认它们的职责。

```text
MetricFlowEngine.explain
└─ _create_execution_plan
   ├─ MetricFlowQueryParser.parse_and_validate_query → MetricFlowQuerySpec
   ├─ DataflowPlanBuilder.build_plan                              ← 外层
   │  └─ _build_query_output_node
   │     ├─ DepthFirstSearchMetricEvaluationPlanner.build_plan    ← 本文
   │     │  └─ 返回 MetricEvaluationPlan
   │     └─ 遍历这张图，把每个求值节点转成数据流分支
   └─ 将 DataflowPlan 转成执行计划并渲染 SQL
```

[调用处](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L371) 传入七份指标规格、三个分组项、谓词下推状态和过滤规格工厂。具体怎么从请求和 YAML 凑齐这四项，见 [前置数据组装](./inputs.md)。这里先看第一个元素的字段，省略部分类型和默认字段。

```text
MetricQueryElement
├─ metric_spec                         本次要算哪个指标
│  ├─ element_name = "signup_index"
│  ├─ where_filter_specs = (地区在 east / west, VIP 为真)
│  └─ alias = offset_window = offset_to_grain = None
└─ query_properties                    在什么条件下算
   ├─ group_by_item_specs = {user__region, user__vip_flag, metric_time__day}
   └─ predicate_pushdown_state
      ├─ time_range_constraint = 2024-01-01 至 2024-01-07
      ├─ pushdown_enabled_types = {TIME_RANGE_CONSTRAINT}
      └─ where_filter_specs = ()
```

[`MetricSpec`](../../metricflow_semantics/specs/metric_spec.py#L21) 表达本次引用。YAML 中的公式、聚合方式、语义模型仍由 [`get_metric(element_name)`](../../metricflow_semantics/semantic_graph/lookups/manifest_object_lookup.py#L159) 查到的 `Metric` 提供。[`MetricQueryElement.create`](../../metricflow/metric_evaluation/plan/query_element.py#L150) 把引用和 [`MetricQueryPropertySet`](../../metricflow/metric_evaluation/plan/query_element.py#L86) 包在一起。`filter_spec_factory` 在展开依赖时使用，不进入元素的相等性比较。

### 复用为什么能命中？

第 1 轮展开 I 会新建一个 R 元素。另一个 R 元素在顶层初始化时已经存在。两者的 `MetricSpec` 都带相同两条过滤、无别名和偏移，分组和下推状态也相等。它们是两个对象，却能查到同一个字典条目。

在 [第 137 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L137) 第一次停住时，可在调试器分别执行下列表达式。

```python
input_query_elements[0].metric_name                       # 'orders_per_signup'
input_query_elements[0] is top_level_query_elements[1]    # False
input_query_elements[0] == top_level_query_elements[1]    # True
input_query_elements[0] in query_element_to_node          # False，尚未建好
```

如果只给分子的 `order_lines` 引用加一条过滤，分子和直接输出的 `order_lines` 就有不同的 `where_filter_specs`，不能共用这条记录。反过来，仅调整分组项的排列不会改变分组集合，`FrozenOrderedSet` [保留遍历顺序，按集合计算哈希](../../metricflow_semantics/toolkit/collections/ordered_set.py#L115)。

## 3. 读主循环时，盯住三个变量

| [第 67–84 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L67) | 里面是什么 | 为什么需要它 |
| --- | --- | --- |
| `query_elements_to_process` | 右端出栈的 `list` | 记住待处理项和等输入准备好的父项，允许重复 |
| `query_element_to_node` | `MetricQueryElement → MetricQueryNode` | 只记录已完成的元素。命中就跳过，避免重复建节点 |
| `evaluation_plan` | [`MutableMetricEvaluationPlan`](../../metricflow/metric_evaluation/plan/me_plan.py#L227) | 累积节点和依赖边，最终返回给 Builder |

另外保留原始元组 `top_level_query_elements`。栈会被弹空，收尾时仍要知道用户点名了哪些指标，以及它们的原始顺序。

下面是对 [第 86–168 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L86) 的**等价流程伪代码**。短名 `stack`、`done`、`plan` 分别代表上表三个变量。

```python
stack = list(reversed(top_level_query_elements))
while stack:
    item = stack.pop()
    if item in done:
        continue

    node = try_create_base_node(item)
    if node is None:
        inputs = direct_inputs(item)
        missing = [child for child in inputs if child not in done]
        if missing:
            stack.append(item)              # 记住父项，稍后再检查
            stack.extend(reversed(missing)) # 让第一个输入最先出栈
            continue
        node = create_derived_node(item)
        plan.add_node(node)
        for child in inputs:
            connect(plan, node, done[child], item.metric_spec, child.metric_spec)
    else:
        plan.add_node(node)
    done[item] = node
```

**关键不变量**是 `done` 中的派生节点已经连好所有直接输入。某项在栈中只能说明以后还会遇到它。第一次看到 R 时，它虽然也在顶层栈中，但未完成，所以还得为 I 优先处理它。

## 4. 跟着单测走完 12 次出栈

`I` 指数，`R` 比率，`G` 收入，`Q` 销量，`L` 明细行数，`U` 注册数，`C` 补零明细行数。下表是实测轨迹，**每行给出操作后的栈，右端下一次弹出**。点击轮次可跳到图解的对应状态。

| 轮次 | 弹出 | 操作 | 栈底 → 栈顶 | 节点 / 边 |
| --- | --- | --- | --- | --- |
| [0](./index.html#0) | — | 7 个顶层元素逆序入栈 | `C U L Q G R I` | 0 / 0 |
| [1](./index.html#1) | I | I 等 R，压回 I，再压 R | `C U L Q G R I R` | 0 / 0 |
| [2](./index.html#2) | R | R 等 L、U，压回 R，再压 U、L | `C U L Q G R I R U L` | 0 / 0 |
| [3](./index.html#3) | L | 建 `smp_0`，绑定 `order_detail` | `C U L Q G R I R U` | 1 / 0 |
| [4](./index.html#4) | U | 建 `smp_1`，绑定 `user` | `C U L Q G R I R` | 2 / 0 |
| [5](./index.html#5) | R | 建 `drv_0`，加 R → L、R → U | `C U L Q G R I` | 3 / 2 |
| [6](./index.html#6) | I | 建 `drv_1`，加 I → R | `C U L Q G R` | 4 / 3 |
| [7](./index.html#7) | R | 命中 `drv_0`，跳过 | `C U L Q G` | 4 / 3 |
| [8](./index.html#8) | G | 建 `smp_2`，绑定 `order_detail` | `C U L Q` | 5 / 3 |
| [9](./index.html#9) | Q | 建 `smp_3`，绑定 `order_detail` | `C U L` | 6 / 3 |
| [10](./index.html#10) | L | 命中 `smp_0`，跳过 | `C U` | 6 / 3 |
| [11](./index.html#11) | U | 命中 `smp_1`，跳过 | `C` | 6 / 3 |
| [12](./index.html#12) | C | 建 `smp_4`，绑定 `order_detail` | 空 | 7 / 3 |
| [收尾](./index.html#13) | — | 建 `tpl_0`，按请求顺序加 7 条边 | 空 | 8 / 10 |

12 次 `pop` 可以从两面核对。入栈共 7 个初始项、2 个回栈父项和 3 个新展开的输入。出栈后发生 2 次等待、7 次建指标节点和 3 次命中复用。顶层节点在循环外添加，不参与 `pop`。

### 第 1–2 轮，父项如何等输入？

[`_create_base_metric_query_node`](../../metricflow/metric_evaluation/dfs_me_planner.py#L193) 对 derived 和 ratio 返回 `None`。于是 I、R 都要展开。每次只走一层，调用链中有三个容易混淆的动作。

1. [`_get_input_metric_query_elements_for_derived_metric`](../../metricflow/metric_evaluation/dfs_me_planner.py#L227) 取出当前引用携带的过滤，默认沿用分组和下推状态。
2. 基类 [`_build_input_metric_specs_for_derived_metric`](../../metricflow/metric_evaluation/metric_query_planner.py#L54) 读 `metric.input_metrics`，为每个输入创建新 `MetricSpec`。过滤按“输入引用上的过滤 → 当前父指标定义的过滤 → 从父引用传来的过滤”依次追加，并保留输入引用自己的别名和偏移。注意进入的是 `MetricEvaluationPlanner` 中的方法。
3. 把新规格包装成 `MetricQueryElement` 后，[主循环](../../metricflow/metric_evaluation/dfs_me_planner.py#L130) 只将尚未完成的输入逆序压栈。R 的输入顺序是 `(L, U)`，所以栈尾依次追加 `R, U, L`，先处理分子 L。

本例前两类过滤都为空，沿 `I → R → L/U` 传下去的始终是相同的地区和 VIP 条件。R 在第 2、5 轮都从自己的规格重新构造输入，条件不会从两条累加成四条。第 7 轮命中已完成的节点，直接跳过展开。

> **另一个分支，本例未触发。** 当正在展开的父引用有时间偏移时，[第 244–259 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L244) 会 [补上过滤所需的分组和自定义时间粒度对应的基础粒度](../../metricflow/metric_evaluation/metric_query_helper.py#L29)，换成禁用下推的新状态，停止向输入传递当前引用上的过滤。这样能保留偏移前需要的数据。定义和输入引用各自的过滤仍按作用域收集。C 的连接时间脊配置不属于这种偏移。

### 第 3–6 轮，输入齐了才连边

L 和 U 都是 simple。规划器用 `metric.type_params.metric_aggregation_params.semantic_model` 取得模型名，转成 `SemanticModelId`，用单元素 `metric_specs=(metric_spec,)` 创建 [简单指标节点](../../metricflow/metric_evaluation/plan/me_nodes.py#L133)，加入图和字典。累计指标、转化指标在这个 DFS 中也各自有叶子节点类型，本例没有走到。

第 5 轮重新弹出 R，`inputs_that_need_processing == ()`。这时才执行 [第 146–168 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L146)。以下是建边处的源码。

```python
for input_query_element in input_query_elements:
    input_query_node = query_element_to_node[input_query_element]
    evaluation_plan.add_edge(
        MetricQueryDependencyEdge.create(
            target_node=derived_metric_query_node,
            target_node_output_spec=current_metric_spec,
            source_node=input_query_node,
            source_node_output_spec=input_query_element.metric_spec,
        )
    )
```

注意循环遍历的是**所有直接输入**。此时 `inputs_that_need_processing` 已经为空，若遍历它，就一条边也加不上。把 [`MetricQueryDependencyEdge.create`](../../metricflow/metric_evaluation/plan/me_edges.py#L47) 的四个参数换成本例的值，会得到下面三条边。

| 加边时机 | `target_node` 使用者 | `target_node_output_spec` | `source_node` 提供者 | `source_node_output_spec` |
| --- | --- | --- | --- | --- |
| 第 5 轮 | `drv_0` | `orders_per_signup` | `smp_0` | `order_lines` |
| 第 5 轮 | `drv_0` | `orders_per_signup` | `smp_1` | `user_signups` |
| 第 6 轮 | `drv_1` | `signup_index` | `drv_0` | `orders_per_signup` |

图底层用 `tail_node = target_node`、`head_node = source_node`。[`MutableGraph.add_edges`](../../metricflow_semantics/toolkit/mf_graph/mutable_graph.py#L58) 同时更新前驱、后继和边索引。因此可以从 R 向两个方向查。

- `plan.source_nodes(R)` 得到 L、U，回答“算 R 要什么”。
- 最终 `plan.target_nodes(R)` 得到 I、顶层，回答“谁需要 R”。

边两端带着具体输出规格，才能区分某个节点的多个输出。分子、分母的角色由 ratio 定义给出，边对象里没有额外的除法运算。R 和 I 的 [派生节点](../../metricflow/metric_evaluation/plan/me_nodes.py#L368) 各自只计算当前指标，`passthrough_metric_specs` 为空。

### 第 7–12 轮和收尾，复用如何影响输出？

第 7 轮遇到的 R 来自最初的顶层列表。它在 [第 90 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L90) 就命中了字典，因此直接 `continue`。第 10、11 轮的 L、U 同理。G、Q、C 则各建一个简单节点。即使 C 和 L 都在 `order_detail` 上求 `SUM(1)`，二者的指标名也不同。

[第 172–191 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L172) 在栈空后新建唯一顶层节点，用原始请求的七份规格设置 `passthrough_metric_specs`。再逐项查字典，连接已有节点。例如 `tpl_0 → drv_0` 两端的规格都是 `orders_per_signup`，表示原样输出。此时字典仍有 7 项，图中已有 8 个节点。

**做一次对照。** 在同一组 DFS 入参上，只把 `metric_specs` 换为 `metric_specs[:1]`，保留其他三个参数。实测得到 5 个节点、4 条边，如下所示。

```text
Top → signup_index → orders_per_signup ─┬→ order_lines
                                        └→ user_signups
```

此时三个中间指标仍要算，顶层只透传 `signup_index`。这也解释了为什么原查询要显式连出七条顶层边。对照只改变规划器输入，没有修改原测试。

## 5. 返回以后，为什么 SQL 的分支数又变了？

从 [Builder 第 394 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L394) 开始是**第二次遍历**。这次已经有图，`find_paths_dfs` 从 `tpl_0` 出发，先交付依赖，再交付使用者。同一个节点经不同路径可能被访问多次。本例共得到 13 条路径，`query_node_to_dataflow_node` 让 8 个节点各转换一次。这个字典的键是求值节点，值是数据流分支末端，和刚才记录已完成元素的字典用途不同。

| 已经建好的求值节点 | 之后才发生的工作 |
| --- | --- |
| [L、U 等简单节点](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2675) | 选源、补齐用户维度、过滤、按天聚合。C 还会 [安排聚合后的时间脊关联](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1723)，SQL 出现 `COALESCE(__calendar_order_lines, 0)`。 |
| [R、I 两个派生节点](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L918) | R 先通过 `CombineAggregatedOutputsNode` 对齐两路输入，再创建 `ComputeMetricsNode`。I 直接用 R 的单路输出。SQL 中能找到 `NULLIF(user_signups, 0)` 和 `orders_per_signup * 100`。 |
| [顶层节点](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2766) | 组合七路输出。外层 [追加排序和限行，再优化数据流](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L228)。本次 SQL 中 G、Q、L 的顶层聚合合成了一路，R 的分子分支仍可单独看到 L。 |

所以求值图里只有一个 L 节点，也不能由此推断数据库只会扫描一次订单表。原测试 [断言 SQL 结构和列序](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294)，没有在数据库上执行 SQL。

## 6. 自己在调试器里复核

在 MetricFlow 仓库根目录运行。如果从服务项目根目录打开终端，先执行 `Set-Location vendor/metricflow`。下面的 PowerShell 命令适用于通过 `uv tool` 安装的 Hatch。若 `hatch` 已在 PATH 中，也可直接用 `hatch` 替代 `& $hatch`。

```powershell
$hatch = Join-Path (uv tool dir --bin) 'hatch.exe'
& $hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

建议只设下面三个断点。

1. [Builder 第 371 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L371) 比较 `query_spec.metric_specs[0].where_filter_specs` 和 `metric_specs[0].where_filter_specs`，从空元组变成两条过滤。
2. [DFS 第 90 行](../../metricflow/metric_evaluation/dfs_me_planner.py#L90) 设条件 `current_query_element.metric_name == "orders_per_signup"`。三次命中分别对应 [第 2 轮](./index.html#2)、[第 5 轮](./index.html#5)、[第 7 轮](./index.html#7)。观察 `len(query_element_to_node)` 依次为 0、2、4。图解显示每轮结束后的状态，断点停在本轮检查前。
3. [Builder 第 394 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L394) 查看局部变量 `me_plan_override`。这时它保存刚生成的计划。可在调试控制台执行以下代码。

```python
plan = me_plan_override
plan.validate()
print(len(plan.nodes), len(plan.edges))  # 8 10
print(self._metric_evaluation_plan_formatter.format_plan(plan).overview_table)
```

[`validate()`](../../metricflow/metric_evaluation/plan/me_plan.py#L56) 会检查唯一顶层节点、边两端的输出规格和透传来源。这是额外的核验步骤。`build_plan` 自身在第 191 行直接返回 `evaluation_plan`。等到 `explain()` 返回后，[`MetricFlowExplainResult`](../../metricflow/engine/metricflow_engine.py#L711) 暴露的是查询规格、数据流计划和执行计划转换结果，想看原始求值图应在上面第三个位置停住。
