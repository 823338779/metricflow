# 第 3 篇 · 数据流怎样变成 SQL 查询结构？

[七篇总览](../README.md) · [上篇的优化结果](../dataflow-plan-dfs/index.html#15) · [分步回放](./index.html#0) · [深入列映射](./columns.md) · [下一篇的 CTE](../cte-branches/README.md)

[case 10](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) 里，报表既要比率 `orders_per_signup`，又要乘以 100 得到 `signup_index`。上篇证明两个地方共享数据流节点 `cm_9`。现在看 SQL，为什么一处是 `orders_per_signup * 100`，另一处又能把原始比率作为单独一列输出？同一段分子、分母的计算会在 SQL 里复制两遍吗？

**跟住这两个动作。** 转换器从报表的输出端开始，递归向上游索取输入。每次返回，调用者得到一个 `SqlDataSet`，既有能接到 `FROM` 或 `JOIN` 的 SQL 节点，又有说明“能引用哪些列”的语义信息。比率的计算体存进 `cm_9_cte`，两处消费方各拿到一个读取它的 SELECT。于是指数可以只输出自己，顶层再从另一路取回比率。

本文按 MetricFlow 提交 `2fe7b184e` 单独跑这个测试。`ss_*` 是本次 SQL SELECT 节点编号，`subq_*` 是生成阶段的表别名。重复跑其他测试、改优化选项或提前调用会分配编号的方法，都可能改变观测值。定位时优先用指标名和父子关系。

## 1. 先把转换放回完整调用链

[第二篇](../dataflow-plan-dfs/README.md) 结束时，`DataflowPlanBuilder.build_plan` 已经把顶层七路合成五路，留下 `dfpo_0` 的 48 个不同数据流节点。此时能知道报表要组合哪些结果，但 `cao_3` 上还找不到 SQL 的四个 `FULL OUTER JOIN` 条件。它们在本篇生成。

```mermaid
flowchart TD
    A["上一篇 · dfpo_0<br/>从 wrd_1 进入"] --> B["选择 O5 选项<br/>找出 4 个 CTE 候选"]
    B --> C["验证输出边界<br/>选用 CTE Visitor"]
    C --> D["递归访问数据流父节点<br/>回传 SqlDataSet"]
    D --> E["重建最外层 SELECT<br/>接上 4 个 CTE 定义"]
    E --> F["SQL 优化器<br/>77 个 SQL 节点变成 42 个"]
    F --> G["封装 SqlPlan · sqp_0<br/>以及输出 InstanceSet"]
    G --> H["Renderer 生成 SQL 文本<br/>再封装任务"]
```

第 4 篇会放大图中**先选择、递归时生成、最后挂载** CTE 的过程。第 5 篇研究优化器。两部分都发生在 `convert_to_sql_plan` 返回之前。读代码时按下表跨文件跳转。

| 入口 | 当前要解决的问题 | 本例的答案 |
| --- | --- | --- |
| [Engine 选择列序并提交计划](../../metricflow/engine/metricflow_engine.py#L689) | 用户为什么把日期放在两个维度之间？ | `INPUT_ORDER` 创建 `InputOrderPreservingOrderer`，稍后才用到 |
| [执行计划转换器](../../metricflow/execution/dataflow_to_execution.py#L145) | 从哪个节点开始生成 SQL？ | `dataflow_plan.sink_node.accept(self)`，这里的 `self` 负责组织执行任务 |
| [处理写入结果集的节点](../../metricflow/execution/dataflow_to_execution.py#L104) | 任务需要什么？ | 先调用 [`_convert_to_sql_plan`](../../metricflow/execution/dataflow_to_execution.py#L89)，得到结构后才能渲染并创建任务 |
| [SQL 转换器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L111) | 本次允许哪些转换？ | [O5](../../metricflow/sql/optimizer/optimization_levels.py#L66) 允许 CTE，准备三个 SQL 优化器。本例一次成功，未降级重试 |
| [最后一次分派到 `wrd_1` 的 SQL 处理方法](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L220) | 报表最后一层 SELECT 读什么？ | 在 SQL Visitor 中向 `obl_1` 要输入，递归开始 |

同一个 [`wrd_1.accept(visitor)`](../../metricflow/dataflow/nodes/write_to_data_table.py#L38) 先后接收不同的 Visitor。第一次进入任务转换器，返回类型是 `ConvertToExecutionPlanResult`。它内部发起第二次分派，这次进入 SQL Visitor，返回 `SqlDataSet`。看到同名的 `visit_write_to_result_data_table_node`，先看 `type(self).__name__`，就能判断当前所处的层次。

## 2. 决定用哪个 Visitor，谁来负责递归？

[第 129–139 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L129) 从优化后的数据流图选出 `sma_10001`、`sma_10002`、`cm_8`、`cm_9`。此时只有候选节点集合，还没有四段 CTE 定义。

进入 [`convert_using_specifics`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L173) 后，`pending_nodes` 和 `visited` 先检查维度值映射是否紧挨最终输出。本例没有这种映射。[第 202–220 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L202) 根据候选集合选择入口。下面保留关键调用，省略构造参数。

```python
if not nodes_to_convert_to_cte:
    visitor = DataflowNodeToSqlSubqueryVisitor(...)
    data_set = visitor.get_output_data_set(dataflow_plan_node)
else:
    visitor = DataflowNodeToSqlCteVisitor(...)
    data_set = dataflow_plan_node.accept(visitor)
```

[`DataflowNodeToSqlCteVisitor`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L84) 继承了普通子查询 Visitor。它负责在当前节点决定是否生成 CTE。真正懂排序、聚合和指标计算的逻辑仍在父类中。以 [`cm_9` 的分派](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L210) 为例，`_default_handler` 接收到的方法是 `super().visit_compute_metrics_node`。父类方法执行时，`self` 仍是这个 CTE Visitor 实例，所以下一次请求父节点时，仍然有机会生成或读取 CTE。

最重要的递归入口只有几行。[`get_output_data_set` 原文](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L218) 如下。

```python
if node not in self._node_to_output_data_set:
    result = node.accept(self)
    self._node_to_output_data_set[node] = result
    return result

return self._node_to_output_data_set[node].with_copied_sql_node()
```

- **向上找输入。** 排序方法调用 `self.get_output_data_set(node.parent_node)`。组合方法则依次请求 `node.parent_nodes` 中的每一个。
- **回到调用者。** 子方法返回 `SqlDataSet`，当前方法才有足够信息建立自己的 SELECT，并将结果交给更外层。各层的局部变量保存在 Python 调用栈里。
- **同一输入再次被请求。** 直接从字典取出数据集，[复制 SQL 节点，沿用原来的 `instance_set`](../../metricflow/dataset/sql_dataset.py#L64)。本次这条路径提前处理了全部 7 次复用。

与上篇对照，上篇的外层 `for path in ...` 先拿到完整路径，才检查末节点是否转换过。这里在**递归进入父节点之前**先查缓存，命中就不再走那条分支。根 `wrd_1` 在 CTE 入口直接 `accept`，因此 48 个不同节点只产生 47 个普通缓存项。沿 54 条父边发起 54 次请求，恰好为 47 次首次转换加 7 次复用。

## 3. 顺着指数下探，再带着 SQL 回来

[打开回放](./index.html#1)。这里的箭头表示当前处理方法向谁要输入。每个名字代表一层数据流节点，省略同一层中的 `accept` 和辅助函数。

```text
wrd_1 → obl_1 → cao_3 → cm_10 → cm_9 → cao_2 → cm_7 → am_0
      → pfe_2 → wcc_0 → pfe_1 → jso_0 → ctr_0 → sma_10001 → rss_10001
```

到达第一个读表节点时，外层那 14 个数据流节点都还在等结果。比如 `cao_3` 尚未收到第一个父分支，`cm_9` 连分子列都还没拿到。此后每当一个父分支返回，调用者会检查是否还需要别的输入。`jso_0` 需要用户维度，`cao_2` 还需要注册数。**回到分叉位置并不意味着这一层就完成了。**

下面改用数据供给方向，箭头从生成输入的一侧指向使用它的 SELECT。图中省略了选列、时间变换、过滤等步骤，实线表示数据供给，虚线表示按名字引用 CTE。

```mermaid
flowchart TD
    O["订单明细 + 用户维度"] --> A["am_0 → cm_7<br/>order_lines"]
    U["注册数据"] --> B["am_1 → cm_8<br/>user_signups"]
    A --> J["cao_2 · ss_186<br/>组合两路聚合结果"]
    B -.-> J
    J --> R["cm_9 · ss_187<br/>比率计算体"]
    R -.-> X["ss_188 · 读取 cm_9_cte"]
    R -.-> Y["ss_190 · 再次读取 cm_9_cte"]
    X --> I["cm_10 · ss_189<br/>signup_index"]
    I --> T["cao_3 · ss_229<br/>五路报表"]
    Y --> T
    M["cm_15 · 收入、销量、明细数"] --> T
    B -.-> T
    C["cm_13 · 日历明细数"] --> T
    T --> S["obl_1 → wrd_1<br/>排序限行 → 调整输出列序"]
```

### 3.1 从原始列到可以做除法的两列

| 回放 | 返回时完成的事情 | 接收方拿到的结果 |
| --- | --- | --- |
| [读源](./index.html#2) | [`rss_10001`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L387) 复制数据源已有的 SELECT，保留其语义实例。再向外处理指标时间、日期范围和用户维度 | 订单主支按下单日期限制，地区与 VIP 来自用户模型 |
| [分子](./index.html#3) | 选列和过滤后，[`am_0`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L550) 按天、地区、VIP 汇总 `__order_lines`。`cm_7` 将它暴露为指标 | `ss_174`，三列分组加 `order_lines` |
| [分母](./index.html#4) | `cao_2` 收到分子，接着才进入 `cm_8`。它按注册日期计算 `user_signups`，并生成 CTE 定义 | `ss_185`，读取 `cm_8_cte`，三列分组加 `user_signups` |
| [组合](./index.html#5) | [`cao_2`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1127) 检查两套分组规格相同，采用 `FULL OUTER JOIN`，对合并后的键再分组 | `ss_186`，三列分组加分子、分母共五列 |

例如 `am_0` 与它的父查询都输出名为 `__order_lines` 的列，一个是已聚合值，一个是明细输入。它们如何被区分？为什么这里还出现 `MAX`？可对照 [列映射与 JOIN 细节](./columns.md)。

### 3.2 同一比率，一次计算定义、两处读取

1. [`cm_9` 走比率分支](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L638)。它以 `subq_25` 引用 `ss_186`，把 `order_lines` 和 `user_signups` 两个列引用装进 `SqlRatioComputationExpression`。返回的 SELECT `ss_187` 只保留三列分组和 `orders_per_signup`。[回放比率](./index.html#6)
2. [CTE 外层处理器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L163) 把 `ss_187` 作为 `cm_9_cte` 的定义保存。交给 `cm_10` 的是另一个 SELECT `ss_188`，它读的是 `cm_9_cte`。缓存保存这份读取结果。
3. [`cm_10` 走派生指标分支](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L692)。它读取比率列，按 YAML 里的表达式生成 `SqlStringExpression`，输出 `signup_index`。没有透传比率。此时 `cao_3` 才收到第一个结果 `ss_189`。[回放指数](./index.html#7)
4. `cao_3` 紧接着索取第二个输入 `cm_9`。缓存返回读取节点的副本 `ss_190`，两次读取共用 `InstanceSet`。不会重进 `cao_2`，也没有第二份比率定义。[回放缓存命中](./index.html#8)

在 [完整 SQL](../case-10.sql) 里搜索 `cm_9_cte` 可以找到一次定义与两处读取。这只说明生成出来的 SQL 如何组织。数据库最终是否物化 CTE、执行多少次，要由数据库决定。

### 3.3 顶层如何用五路凑齐七个指标

[`cao_3` 的父分支表](./index.html#10) 按实际接收顺序排列。表中的别名由这一层分配，后续优化器可以改写它们。

| 次序 | 请求的数据流节点 | 返回的 SQL 节点 | 局部别名 | 带回的指标 |
| --- | --- | --- | --- | --- |
| 1 | `cm_10` | `ss_189` | `subq_27` | `signup_index` |
| 2 | `cm_9` | `ss_190` | `subq_28` | `orders_per_signup` |
| 3 | `cm_15` | `ss_203` | `subq_38` | `gross_revenue`、`units_sold`、`order_lines` |
| 4 | `cm_8` | `ss_204` | `subq_39` | `user_signups` |
| 5 | `cm_13` | `ss_228` | `subq_57` | `calendar_order_lines` |

注意两个明细数的去向。比率内部用 `cm_7` 算分子。报表直接显示的 `order_lines` 和收入、销量一起从 `cm_15` 取得。这正是[上篇 SOURCE_SCAN 优化](../dataflow-plan-dfs/branches.md)对 SQL 的影响。

[第 1136–1209 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1136) 把第一路放入 `from_source`，其余四路放入 `join_descs`，合并重复分组，得到 3 + 7 = 10 列。[`SqlSelectStatementNode.create`](../../metricflow/sql/sql_select_node.py#L109) 用下面这行代码把上游接成图。

```python
parent_nodes = (from_source,) + tuple(x.right_source for x in join_descs) + cte_sources
```

所以，组合查询 `ss_229` 的五个父节点来自 1 个 FROM 和 4 个 JOIN。稍后挂上 CTE 的最外层 `ss_232` 也有五个父节点，来源却是 1 个 FROM 和 4 个 CTE 定义。**仅凭父节点数量无法分辨查询在做什么**，需要查看对应字段。

## 4. 为什么走完递归还要再建一次 SELECT？

[`obl_1`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L812) 把日期升序、收入降序、地区升序和 `limit=20` 放进 `ss_230`。[`wrd_1`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L851) 在外面再建 `ss_231`，把列交给 [`InputOrderPreservingOrderer`](../../metricflow/plan_conversion/to_sql_plan/output_column_orderer.py#L135)，把日期从首列移到地区和 VIP 之间。这里一个决定行的顺序，另一个决定列的顺序。

回到 [`convert_using_specifics` 第 221 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L221)，四个 CTE 虽然都已保存，`ss_231.cte_sources` 还是空的。第 229–241 行保留原 SELECT 的列和来源，将四个定义放进 `cte_sources`，产生 `ss_232`。它仍然直接读取 `ss_230`，没有再套一层 `FROM ss_231`。[回放挂载](./index.html#12)

| 观察位置 | 最外层 SELECT | CTE 数 | JOIN 数 | LIMIT |
| --- | --- | --- | --- | --- |
| [递归刚返回](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L221) | `ss_231` | 0 | 0 | `None` |
| [第一次进入优化循环](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258) | `ss_232` | 4 | 0 | `None` |
| [完成三次优化](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L277) | `ss_449` | 4 | 4 | 20 |

这些数只描述当时的最外层。优化前，JOIN 在 `ss_229`，LIMIT 在 `ss_230`。优化后，它们被放进同一个最外层 SELECT。按 `parent_nodes` 递归，以对象身份去重，整个 SQL 图从 77 个节点变成 42 个，其中 24 个 SELECT、4 个 CTE 和 14 个表引用。表达式节点另计。

[最后返回](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L277) 的 `ConvertToSqlPlanResult` 同时保存 `data_set.instance_set` 和以优化后节点为 `render_node` 的 [`SqlPlan`](../../metricflow/sql/sql_plan.py#L150)。本例没有输出值映射，`display_columns` 为空。`SqlPlan` 交给 [Renderer](../../metricflow/execution/dataflow_to_execution.py#L100) 才生成最终文本。

## 5. 在同一次测试中复核

从 `vendor/metricflow` 运行。若 Hatch 由 `uv tool` 安装，可在 PowerShell 中使用下面的命令。

```powershell
$hatch = Join-Path (uv tool dir --bin) 'hatch.exe'
& $hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

**断点一，确认入口。** 在 [第 220 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L220) 查看以下表达式。依次得到 `'wrd_1'`、`48` 与四个候选名。`visited` 的 48 项来自输出边界验证。

```python
dataflow_plan_node.node_id.id_str
len(visited)
sorted(n.node_id.id_str for n in nodes_to_convert_to_cte)
```

**断点二，确认回传。** 走到 [第 221 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L221)。下面表达式分别返回 47、`'ss_231'`、0 和四个 CTE 名称。

```python
len(to_sql_cte_visitor._node_to_output_data_set)
data_set.sql_node.node_id.id_str
len(data_set.sql_node.cte_sources)
[c.cte_alias for c in to_sql_cte_visitor.generated_cte_nodes()]
```

**断点三，比较根节点。** [第 258 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258) 的循环头会经过四次，包括退出循环的那一次。观察 `ss_232 → ss_291 → ss_425 → ss_449`，后两次根节点已包含排序限行和四路 JOIN。

```python
(sql_node.node_id.id_str, len(sql_node.cte_sources), len(sql_node.join_descs), sql_node.limit)
```

**断点四，回到报表。** 在 [原测试第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291)，从 `result` 取回结构化计划。预期看到 `sqp_0`，前 3 列与 `group_by_names` 相同，后 7 列与 `metric_names` 相同。

```python
converted = result.convert_to_execution_plan_result.convert_to_sql_plan_result
root = converted.sql_plan.render_node
print(converted.sql_plan.dag_id.id_str)
assert tuple(c.column_alias for c in root.select_columns) == group_by_names + metric_names
```

[继续跟踪列名、表达式和 JOIN](./columns.md) · [第 4 篇，为什么恰好选中这四个 CTE？](../cte-branches/README.md)
