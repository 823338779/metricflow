# 第 7 篇 · 337 行 SQL，为什么只有一个任务？

[系列总览](../README.md) · [上篇的 SQL 渲染](../sql-renderer/README.md) · [逐步回放](./index.html#0) · [跟着 query() 跑一次内存实验](./execution.md) · [原始单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)

在 [第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291) 停下。报表 SQL 已经有四个 CTE、五路输入、三个分组和七个指标。把调试器展开到 `result.execution_plan.tasks`，却只看到一个 `SelectSqlQueryToDataTableTask`。它执行过了吗？

**原单测生成 1 个任务，执行 0 个任务。** SQL 中的聚合、关联和 CTE 都属于同一条语句。MetricFlow 给客户端准备一个读取结果的任务。`explain()` 把它连同计划一起返回，测试随后解析 SQL。要看任务真的跑起来，本文还提供一次独立的 [DuckDB 内存实验](./execution.md)，沿用同一个请求，实际得到三行报表。

以下记录基于 MetricFlow 提交 `2fe7b184e`。`ep_0`、`rsq_0` 等编号来自单独运行原测试时的观察。先跟踪数据如何交接，再对照编号。

## 1. 回到第 3 篇之前，找出谁一直在等 SQL

[`MetricFlowEngine.explain`](../../metricflow/engine/metricflow_engine.py#L718) 和 [`MetricFlowEngine.query`](../../metricflow/engine/metricflow_engine.py#L546) 分别调用同一个 [`_create_execution_plan`](../../metricflow/engine/metricflow_engine.py#L581)。先看原测试选择的左边入口。图中实线表示调用或返回，虚线表示另一次请求的路径。

```mermaid
flowchart TD
    A["原单测 · explain()"] --> P["_create_execution_plan"]
    B["独立请求 · query()"] -.-> P
    P --> Q["解析请求，构建数据流计划<br/>第 1、2 篇"]
    Q --> D["wrd_1.accept(执行计划转换器)"]
    D --> S["递归构造 SQL、处理 CTE 和优化<br/>第 3、4、5 篇"]
    S --> R["第 6 篇 · 渲染 SQL 与绑定参数"]
    R --> T["回到同一个 Visitor<br/>创建任务 rsq_0 和计划 ep_0"]
    T --> E["MetricFlowExplainResult"]
    E --> X["explain 返回给测试<br/>打印、解析、断言"]
    E -. "query 取出任务" .-> Y["SequentialPlanExecutor<br/>运行 SQL，返回数据"]
```

[第 621 行](../../metricflow/engine/metricflow_engine.py#L621) 解析请求。带指标的 case 10 从 [第 664 行](../../metricflow/engine/metricflow_engine.py#L664) 进入前两篇。等 `DataflowPlanBuilder.build_plan` 返回，计划已经过扫描优化，唯一输出节点是 `wrd_1`。

| 时刻 | 正在处理的对象 | 下一层为什么需要它 |
| --- | --- | --- |
| [引擎第 682–709 行](../../metricflow/engine/metricflow_engine.py#L682) | 检查输出端数量，创建 `DataflowToExecutionPlanConverter`，选定 `O5` 和 `InputOrderPreservingOrderer` | 需要知道输出目标、优化级别、方言和请求列序 |
| [转换器第 154–155 行](../../metricflow/execution/dataflow_to_execution.py#L154) | 记住列排序器，调用 `dataflow_plan.sink_node.accept(self)` | [`wrd_1.accept`](../../metricflow/dataflow/nodes/write_to_data_table.py#L39) 把控制权交给处理内存结果表的方法 |
| [第 106 行](../../metricflow/execution/dataflow_to_execution.py#L106) | `_convert_to_sql_plan(node)` 进入 [第 3 篇](../dataflow-to-sql/README.md) | 先选公共分支，递归转换时处理 [CTE](../cte-branches/README.md)，经 [优化](../sql-optimization/README.md) 后得到 `sqp_0` |
| [第 107 行](../../metricflow/execution/dataflow_to_execution.py#L107) | `_render_sql(...)` 进入 [第 6 篇](../sql-renderer/README.md) | 从 `ss_449` 开始递归，拿到 `SqlPlanRenderResult` |
| [第 108–121 行](../../metricflow/execution/dataflow_to_execution.py#L108) | 创建任务，装入执行计划，返回三份结果 | 调用方既能查看 SQL 的结构，也能取得待执行的完整语句 |

**为什么先读完第 6 篇才回来看第 106 行？** 这个 Visitor 的第 106 行发起了第 3–5 篇的工作，第 107 行发起第 6 篇的工作。两次调用都返回之后，才轮到它封装执行计划。若想一次跨过 SQL 转换细节，可以在第 106 行按“步过”，观察下一行新增的局部变量。[回放入口](./index.html#1)

## 2. 按对象边界拆开第 108 行

原代码把几个构造器嵌套在一起。下面将其拆开，变量名用于说明交接顺序。

```python
statement = SqlStatement(render_sql_result.sql, render_sql_result.bind_parameter_set)
task = SelectSqlQueryToDataTableTask.create(
    sql_client=self._sql_client,
    sql_statement=statement,
    display_columns=convert_to_sql_plan_result.display_columns,
)
execution_plan = ExecutionPlan(leaf_tasks=(task,))
```

**先看语句。** [`SqlStatement`](../../metricflow/execution/execution_plan.py#L48) 只包含 SQL 文本和参数集合。两项直接来自上一步的渲染结果。这里没有再次渲染，也没有重新拼接 `WHERE`。本例的 `param_items` 为空元组，日期、地区等值已经写在 [报表 SQL](../case-10.sql#L51) 中。参数为空与过滤条件为空是两件事。

**再看任务。** [`create`](../../metricflow/execution/execution_plan.py#L109) 把客户端也放进任务，留给将来的 `execute()`。默认 `parent_nodes=()` 表示没有前置任务。`display_columns=()` 记录本例无需按显示值映射调整列的类型描述。真正输出的十列已在 [最外层 SELECT](../case-10.sql#L131) 里确定。

**最后看计划。** [`ExecutionPlan.__init__`](../../metricflow/execution/execution_plan.py#L235) 把 `leaf_tasks` 作为 DAG 的 `sink_nodes`。这里唯一的终点也是唯一的任务。计划编号是 `ep_0`，任务编号是 `rsq_0`。[`task_id`](../../metricflow/execution/execution_plan.py#L42) 直接返回 `node_id`，后面取结果时会用到这个键。[回放封装](./index.html#3)

```mermaid
flowchart TD
    A["MetricFlowExplainResult"] --> B["dataflow_plan · dfpo_0"]
    A --> C["convert_to_execution_plan_result"]
    C --> D["convert_to_sql_plan_result<br/>sql_plan · sqp_0"]
    C --> E["render_sql_result<br/>SQL 文本 + 参数"]
    C --> F["execution_plan · ep_0"]
    F --> G["唯一任务 rsq_0<br/>parent_nodes 为空"]
    G --> H["sql_statement"]
    G --> I["sql_client"]
    E -. "字段来自同一批对象" .-> H
```

图中展示的是**对象持有关系**。如果只画执行计划的任务依赖，整张图只剩下 `rsq_0` 一个节点，边数为零。

### 三个看起来相似的“父节点”

| 从哪里开始追 | `parent_nodes` 表示什么 | 本例可见的差别 |
| --- | --- | --- |
| [数据流](../dataflow-plan-dfs/README.md) | 算出当前分支所需的上游操作 | 顶层组合 `cao_3` 有五个输入 |
| [SQL 计划](../dataflow-to-sql/README.md) | SQL 对象持有的 FROM、JOIN 输入和 CTE 定义等 | [`SqlSelectStatementNode.create`](../../metricflow/sql/sql_select_node.py#L109) 把三类对象合在一起。最外层有 1 个 FROM、4 个 JOIN 右侧输入和 4 个 CTE 定义 |
| [执行计划](../../metricflow/execution/execution_plan.py#L232) | 当前任务开始之前必须完成的任务 | `rsq_0` 没有前置任务。四个 CTE 和主体 SELECT 一起提交给数据库即可 |

还要区分“列出任务”和“运行任务”。[`ExecutionPlan.tasks`](../../metricflow/execution/execution_plan.py#L246) 从末端递归收集父任务，再追加自己，读取这个属性只会返回一个元组。真正调用 `current_task.execute()` 的位置在 [执行器第 65 行](../../metricflow/execution/executor.py#L65)。[回放对比](./index.html#4)

## 3. 为什么能直接写 result.sql_statement.sql？

[`ConvertToExecutionPlanResult`](../../metricflow/execution/convert_to_execution_plan.py#L11) 同时返回结构化 SQL、渲染结果和执行计划。引擎在 [第 711 行](../../metricflow/engine/metricflow_engine.py#L711) 把它与查询规格、数据流计划一起装进 `MetricFlowExplainResult`。

```text
result.execution_plan
  取 result.convert_to_execution_plan_result.execution_plan

result.sql_statement
  取 result.execution_plan.tasks
  检查恰好一个任务，且任务带有语句
  返回该任务的 sql_statement
```

这里有两处数量检查。[引擎第 682 行](../../metricflow/engine/metricflow_engine.py#L682) 在转换前限制数据流输出端不能超过一个。[`sql_statement` 属性](../../metricflow/engine/metricflow_engine.py#L293) 在读取时要求任务数量恰为一个，并要求该任务有语句。即使任务 DAG 只有一个终点，如果它有前置任务，展开后也可能超过一个任务。不能仅凭终点数量推断任务数量。

### 原测试如何证明生成结果可靠？

[测试夹具](../../custom_tests/rendered_query_1/conftest.py#L35) 指定 PostgreSQL 方言和渲染器，但底层只提供了一个空的 SQLite 内存引擎。没有为它准备订单、用户和时间脊三张表。[`_show_sql`](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L16) 打印 337 行带注释的 SQL，再通过 [`without_descriptions`](../../metricflow/execution/execution_plan.py#L59) 返回去掉整行说明的版本，共 285 行。这个属性按行检查 `line.strip().startswith("--")`，没有解析或改写其他 SQL 子句。

接着 [`parse_one(sql, read="postgres")`](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L292) 在 Python 里构造 SQLGlot 语法树。此处的 `query` 变量是解析结果，与引擎的 `query()` 方法无关。[回放单测终点](./index.html#6)

| 断言 | 对照哪一处 SQL | 它在保护哪个环节 |
| --- | --- | --- |
| [来源与列序](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294) | [最外层列](../case-10.sql#L131) 和三张物理来源表 | 订单、注册和日历分支都存在，三项分组和七项指标按请求顺序输出 |
| [表达式与补零](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L306) | [比率](../case-10.sql#L66)、[乘 100](../case-10.sql#L148)、[日历补零](../case-10.sql#L252) | 比率的分母保护、指数公式和补零语义都保留到文本层 |
| [地区与 VIP](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L314) | 例如 [注册分支](../case-10.sql#L53) 与 [订单分支](../case-10.sql#L108) | 这次找到 5 个带 IN 的 WHERE，断言只要求至少 2 个，并逐项核对条件，允许将来调整分支合并策略 |
| [排序与行数上限](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L324) | [最后两行](../case-10.sql#L336) | 在最外层语法节点上查 `order` 与 `limit`。某个子查询里碰巧有 `LIMIT 20` 并不足以通过 |

还缺什么证据？即使 SQL 文本结构正确，也无法从这组断言读出某一日的注册数和比率。需要数据才能验证数值。[配套实验](./execution.md) 用三份临时视图走通执行器，再从业务样本手算核对。

## 4. 四个断点验证交接

从 `vendor/metricflow` 运行原测试。

```powershell
hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

**① [转换器第 108 行](../../metricflow/execution/dataflow_to_execution.py#L108)，第一次停下。** 两项转换已经完成。观察输出应为 `('wrd_1', 'ss_449', 337, ())`。

```python
(
    node.node_id.id_str,
    convert_to_sql_plan_result.sql_plan.render_node.node_id.id_str,
    len(render_sql_result.sql.splitlines()),
    render_sql_result.bind_parameter_set.param_items,
)
```

**② [转换器第 117 行](../../metricflow/execution/dataflow_to_execution.py#L117)。** 局部变量 `execution_plan` 已有值。依次确认计划、任务、前置任务和显示映射，再核对两个对象引用。预期 `('ep_0', 'rsq_0', (), (), True, True)`。

```python
task, = execution_plan.tasks
(
    execution_plan.dag_id.id_str,
    task.task_id.id_str,
    task.parent_nodes,
    task.display_columns,
    task.sql_statement.sql is render_sql_result.sql,
    task.sql_statement.bind_parameter_set is render_sql_result.bind_parameter_set,
)
```

**③ [测试第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291)。** 此时 `sql` 还没赋值。沿 `result` 取两条路径，观察 `(True, 337, 285)`。

```python
(
    result.sql_statement is result.execution_plan.tasks[0].sql_statement,
    len(result.sql_statement.sql.splitlines()),
    len(result.sql_statement.without_descriptions.sql.splitlines()),
)
```

**④ [测试第 315 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L315)。** 看断言前的语法树。预期 `(10, True, 5, '20')`。

```python
(
    len(query.named_selects),
    tuple(query.named_selects) == group_by_names + metric_names,
    len(filtered_branches),
    query.args["limit"].expression.this,
)
```

同时给 [执行器第 65 行](../../metricflow/execution/executor.py#L65) 和 [读取任务第 140 行](../../metricflow/execution/execution_plan.py#L140) 加断点。只跑原测试，两处都不会进入。再跑 [独立的 query 实验](./execution.md)，同样两处断点都会命中。多行函数调用有时会在同一行暂停两次，可通过 `step into` 观察实际调用次数。

## 5. 带着一个问题回到第一篇

`signup_index` 和 `orders_per_signup` 都出现在任务中的 SQL 里，数据库会收到几次报表请求？

[第 1 篇](../metric-evaluation-dfs/README.md) 解释两个使用者如何指向同一个比率。[第 2 篇](../dataflow-plan-dfs/README.md) 复用了计算分支。[第 3 篇](../dataflow-to-sql/README.md) 和 [第 4 篇](../cte-branches/README.md) 解释一份比率定义为什么能产生两处 SELECT 读取。[第 5 篇](../sql-optimization/README.md) 保住两处读取需要的列。[第 6 篇](../sql-renderer/README.md) 把定义和引用写进同一条 SQL。最后，原测试只取出这条 SQL。切换到本篇的 [内存实验](./execution.md) 时，单个任务向客户端提交一次报表查询。数据库内部会怎样执行这四个 CTE，需要结合具体数据库的物理计划另行判断。

[回到七篇总览](../index.html) · [从第一篇重新追踪](../metric-evaluation-dfs/index.html#0) · [继续看任务执行过程](./index.html#7)
