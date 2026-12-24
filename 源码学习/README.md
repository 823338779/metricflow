# MetricFlow 源码学习 · 从一条报表请求到 SQL 任务

[打开七篇交互导览](./index.html) · [原始单测](../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) · [对照完整 SQL](./case-10.sql)

订单明细数除以注册数得到 `orders_per_signup`。报表直接显示这个比率，还要显示它乘以 100 得到的 `signup_index`。**一份比率，两处使用，最后要发几条 SQL？** 追踪这一个值，就能看清七篇各自解决了什么问题。

本例请求 2024 年 1 月 1 日至 7 日、地区为 east 或 west 的 VIP 数据，按地区、日期和 VIP 标记分组。七个指标来自订单明细与用户两个模型，日历指标还要用到时间脊。结果按日期升序、收入降序、地区升序排列，取前 20 行。单测调用 `explain()`，得到一个包含一条 SQL 的任务，**没有向数据库提交这条报表 SQL**。

## 按问题选一篇

每篇可先读讲解，再用浏览器打开同目录的 `index.html`，按左右方向键回放。所有页面可离线使用。已经读完前两篇，可以从 [第 3 篇](./dataflow-to-sql/README.md) 开始。

| 篇 | 本篇回答的问题 | 接下来能看到什么 | 交互 |
| --- | --- | --- | --- |
| 01 | [为什么指数和报表可以共用比率？](./metric-evaluation-dfs/README.md) | `MetricEvaluationPlan` 保留两条指向 `drv_0` 的依赖边 | [第一次 DFS](./metric-evaluation-dfs/index.html#0) |
| 02 | [13 条路径怎样变成 8 次转换？](./dataflow-plan-dfs/README.md) | `cm_2` 被两处引用，扫描优化后比率变成 `cm_9` | [第二次 DFS](./dataflow-plan-dfs/index.html#0) |
| 03 | [怎么把一个数据流操作翻译成 SQL 结构？](./dataflow-to-sql/README.md) | `SqlDataSet` 把语义实例和能提供这些列的 SQL 节点交给下游 | [递归转换](./dataflow-to-sql/index.html#0) |
| 04 | [哪些公共分支适合放到 WITH 里？](./cte-branches/README.md) | 四个 CTE 定义中，`cm_9_cte` 被两处按名称引用 | [公共分支](./cte-branches/index.html#0) |
| 05 | [为什么删掉大量列，节点数却没变？](./sql-optimization/README.md) | 先裁列再减少子查询，最后简化别名。最外层始终保留十列 | [SQL 优化](./sql-optimization/index.html#0) |
| 06 | [子查询、表达式和 CTE 怎样排成文本？](./sql-renderer/README.md) | PostgreSQL 渲染器返回 SQL 和绑定参数 | [渲染](./sql-renderer/index.html#0) |
| 07 | [SQL 已经打印出来，是否执行过？](./execution-plan/README.md) | `ExecutionPlan` 中只有一个任务。继续对照 `query()` 的执行入口 | [任务与执行](./execution-plan/index.html#0) |

## 把阅读顺序还原成调用顺序

第 3 篇讲递归转换的主线，第 4 篇把其中的 CTE 处理单独拆开。实际执行时，先找公共分支，递归转换时才生成各个定义和引用。第 7 篇的转换器也很早就进入了调用栈，等第 3–6 篇的工作返回后才创建任务。

```mermaid
flowchart TD
    A["case 10 · explain()"] --> B["01 指标求值图<br/>8 个节点，10 条依赖边"]
    B --> C["02 数据流图<br/>按对象计 56 → 48 个节点"]
    C --> D["07 从 wrd_1 进入执行计划转换器"]
    D --> E["04 分析哪些上游分支共享"]
    E --> F["03 递归转换数据流节点<br/>04 途中创建 CTE 定义和引用"]
    F --> G["挂入 4 个 CTE 定义<br/>根 ss_232，77 个 SQL 节点"]
    G --> H["05 优化根节点，再封装 SqlPlan<br/>根 ss_449，42 个 SQL 节点"]
    H --> I["06 渲染 SQL 文本和绑定参数"]
    I --> J["07 封装任务 rsq_0，返回执行计划 ep_0"]
    J --> K["本例返回 MetricFlowExplainResult<br/>测试解析 SQL，断言通过"]
    J -. "如果调用的是 query()" .-> L["执行器调用任务，再访问数据库"]
```

从 [Engine 第 707 行](../metricflow/engine/metricflow_engine.py#L707) 单步进入，先看 [`sink_node.accept(self)`](../metricflow/execution/dataflow_to_execution.py#L155)，再看 [处理 `WriteToResultDataTableNode` 的方法](../metricflow/execution/dataflow_to_execution.py#L104)。在前两行分别按“步入”，就能看到结构转换和文本渲染的分界。

```python
convert_to_sql_plan_result = self._convert_to_sql_plan(node)  # 03、04、05
render_sql_result = self._render_sql(convert_to_sql_plan_result)  # 06
# 接着用 render_sql_result.sql 和 bind_parameter_set 创建任务，封装 ExecutionPlan（07）
```

**怎样数节点？** SQL 转换后沿 `parent_nodes` 追踪，每个不同对象计一次，得到 59 个 SELECT、4 个 CTE 定义和 14 个表引用，共 77 个节点。名称引用一个 CTE 的 `SqlTableNode` 不会再沿这条名字跳回定义。列内的表达式也是节点，但属于另一层结构。优化后仍有 4 个定义和 14 个表引用，SELECT 只剩 24 个。把所有 SELECT 的输出列数相加，则是 `980 → 254 → 108 → 108`。这解释了第一个优化器为什么已经做了大量工作，图上却还是 77 个节点。

在 [第 5 篇](./sql-optimization/README.md) 比较这些计数，也可用仓库已有的 [数据流 / SQL 双图](../算法讲解/case10拓扑图/sql-node-comparison.html) 查看优化前的对应关系。图中有的箭头展示“谁持有谁的引用”，有的展示“数据提供给谁”，看图时先看图例。

## 沿着最终 SQL 反查上游

[case-10.sql](./case-10.sql) 保存了本例 `result.sql_statement.sql` 的完整文本，保留规划器注释。下表按业务问题安排阅读次序，各行都可以回到 SQL 定位。

| 观察点 | 在最终 SQL 里找什么 | 回到哪一层解释 |
| --- | --- | --- |
| 比率在哪里算？ | [第 66 行](./case-10.sql#L66) 显式转换数值类型，分母用 `NULLIF(user_signups, 0)` | [03](./dataflow-to-sql/README.md) 先对齐两路聚合，再计算指标 |
| 为什么同一个名字读了两次？ | [第 156 行](./case-10.sql#L156) 读给指数乘 100，[第 166 行](./case-10.sql#L166) 读给直接显示的比率 | [01](./metric-evaluation-dfs/README.md) 两个使用者，[02](./dataflow-plan-dfs/README.md) 共享分支，[04](./cte-branches/README.md) 复用名字。数据库是否物化要看数据库自身的计划 |
| 日历明细数有了补零，是否保证每天都有一行？ | [时间脊](./case-10.sql#L276) 保留日期，但 [地区和 VIP 过滤](./case-10.sql#L321) 仍可能排除行。[补零](./case-10.sql#L252) 只处理留下的行 | [02 的日历分支](./dataflow-plan-dfs/branches.md) 决定先后关系，[05](./sql-optimization/README.md) 解释改写的边界 |
| 为什么五路输入能输出七个指标？ | [最外层 SELECT](./case-10.sql#L131) 中收入、销量和直接输出的明细数都读自 `subq_38` | [02 的扫描优化](./dataflow-plan-dfs/branches.md) 合并兼容分支，[06](./sql-renderer/README.md) 渲染已确定的列序 |
| 为什么只限一次行？ | [第 336–337 行](./case-10.sql#L336) 排序和限行放在整张报表最外层 | [02](./dataflow-plan-dfs/README.md) 在组合后加排序限行，[07](./execution-plan/README.md) 把整条 SQL 交给同一个任务 |

## 用一行数据检验自己的理解

[第 7 篇的 DuckDB 实验](./execution-plan/execution.md) 里，用户 1 在 1 月 2 日注册，3 日又下单。先猜一下，3 日那条订单还能计入东区的明细数吗？它能让 3 日的注册数也加一吗？

- **明细数为 1。** 订单分支按下单日取时间，通过用户关联拿到地区和 VIP。这处关联没有要求用户必须在下单当天注册。可对照 [关联条件](./case-10.sql#L103) 和 [选源过程](./dataflow-plan-dfs/branches.md)。
- **注册数为 NULL。** 注册分支按注册日聚合，东区 3 日没有注册分组。两路聚合按地区、日期、VIP [做全外连接](./case-10.sql#L114)，订单这一侧的行保留下来，注册数缺失。此时比率和指数也都是 NULL。
- **为什么这行有用？** 如果先按用户把每条订单和注册记录拼起来再计数，同一名用户就可能被重复计入分母。把求值图里的两个独立输入、数据流图里的两次聚合和最终 SQL 的关联顺序连起来，才能解释这行结果。

## 用一个断点串起最后五篇

在 [原测试第 291 行](../custom_tests/rendered_query_1/test_rendered_query_1.py#L291) 停下，此时 `result` 已有值。下列代码可放在调试控制台中运行。

```python
converted = result.convert_to_execution_plan_result
root = converted.convert_to_sql_plan_result.sql_plan.render_node
(task,) = result.execution_plan.tasks

print(result.dataflow_plan.sink_node.node_id.id_str, root.node_id.id_str, task.node_id.id_str)
print([cte.cte_alias for cte in root.cte_sources])
print([col.column_alias for col in root.select_columns])
assert tuple(col.column_alias for col in root.select_columns) == group_by_names + metric_names
assert converted.render_sql_result.sql == task.sql_statement.sql == result.sql_statement.sql
assert converted.render_sql_result.bind_parameter_set == task.sql_statement.bind_parameter_set
```

本次三个编号依次是 `wrd_1`、`ss_449`、`rsq_0`。在同一个断点能直接看见优化后的数据流计划、SQL 计划和最终执行计划。若想比较优化前的节点，需要往前移到 [SQL 优化循环](../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258)。若要看求值图，则停在 [DataflowPlanBuilder 第 394 行](../metricflow/dataflow/builder/dataflow_plan_builder.py#L394)。

单测用 [`_show_sql`](../custom_tests/rendered_query_1/test_rendered_query_1.py#L16) 打印带说明的 SQL，传给 SQLGlot 解析的是去掉说明的版本。这里的断言验证 SQL 的结构和约束，无法证明某个数据库里实际返回多少行。想验证行数和计算值，可以用第 7 篇的 [隔离执行实验](./execution-plan/execution.md)，在内存 DuckDB 中为同一请求提供一小组可手算的数据。

### 复现

从服务仓库根目录进入 MetricFlow 子模块，使用项目的 Hatch 环境单独运行本例。

```powershell
Set-Location vendor/metricflow
hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

本系列后五篇在 MetricFlow 提交 `2fe7b184e` 上核对。该提交与前两篇标注的版本之间只增加了学习资料。示例编号和 SQL 行号用于定位这次运行，切换版本或运行方式后，优先按指标名、输入关系和查询约束核对。
