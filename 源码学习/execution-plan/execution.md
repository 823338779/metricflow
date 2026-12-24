# 用三份内存视图跑通 query()，亲眼看见结果返回

[回到执行计划主文](./README.md) · [执行过程回放](./index.html#7) · [原始 PostgreSQL 文本](../case-10.sql) · [系列总览](../README.md)

原测试能证明 `orders_per_signup * 100` 出现在 SQL 中。现在把同样的七个指标放到一组可以手算的数据上。**东区 1 月 2 日有两名 VIP 注册、三条 VIP 订单明细，比率应该是多少？如果次日有订单却没有注册，又应该看到什么？**

## 1. 完整的本地实验

这是独立对照，原单测无需修改。两次分别创建计划，使用相同的 [YAML 入口](../../custom_tests/rendered_query_1/conftest.py#L28) 和 [查询字段](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L263)。“同一请求”指指标、分组、日期、过滤、排序、上限、列序及优化级别相同，两次请求的对象和客户端各自独立。

| 比较项 | 原 case 10 | 下面的实验 |
| --- | --- | --- |
| 调用 | `explain(request)` | `query(request)` |
| 方言和数据 | PostgreSQL 渲染，SQLite 空内存后端 | [DuckDB 渲染器](../../metricflow/sql/render/duckdb_renderer.py#L121)，DuckDB 内存库 |
| 输入 | 不访问报表数据 | 4 个用户、5 条订单明细、7 个日历日期 |
| 观察结果 | `MetricFlowExplainResult`，0 次报表查询 | `MetricFlowQueryResult`，1 次报表查询，3 行 10 列 |

在 `vendor/metricflow` 目录，用项目的 Hatch `dev-env` 运行。可以将下面第一段 Python 保存到临时文件，再执行 `hatch run dev-env:python <临时文件路径>`。也可以直接从本文提取执行，后面给出 PowerShell 命令。实验只在进程自己的内存数据库中建 schema 和三个视图，数据都在下面。它不读取线上配置或连接外部服务。

```python
from datetime import datetime
from pathlib import Path

from sqlalchemy import create_engine
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest, OutputColumnOrderMode
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.optimizer.optimization_levels import SqlOptimizationLevel
from metricflow.sql.render.duckdb_renderer import DuckDbSqlPlanRenderer
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory
from tests_metricflow.fixtures.sql_clients.sqlalchemy_client import SqlAlchemyBasedSqlClient

manifest = mf_load_manifest_from_yaml_directory(
    Path("custom_tests/rendered_query_1/yaml").resolve(), {"source_schema": "rendered_query_1"}
)
request = MetricFlowQueryRequest.create(
    metric_names=(
        "signup_index", "orders_per_signup", "gross_revenue", "units_sold",
        "order_lines", "user_signups", "calendar_order_lines",
    ),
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

db = create_engine("duckdb:///:memory:")
with db.begin() as conn:
    conn.exec_driver_sql("CREATE SCHEMA rendered_query_1")
    conn.exec_driver_sql("""
        CREATE VIEW rendered_query_1."user" AS
        SELECT * FROM (VALUES
            (1, DATE '2024-01-02', 'east', true),
            (2, DATE '2024-01-02', 'east', true),
            (3, DATE '2024-01-02', 'west', true),
            (4, DATE '2024-01-02', 'east', false)
        ) AS t(user_id, created_at, region, is_vip)
    """)
    conn.exec_driver_sql("""
        CREATE VIEW rendered_query_1.order_detail AS
        SELECT * FROM (VALUES
            (1, DATE '2024-01-02', 10, 1),
            (1, DATE '2024-01-02', 20, 1),
            (2, DATE '2024-01-02', 30, 2),
            (4, DATE '2024-01-02', 99, 1),
            (1, DATE '2024-01-03', 40, 1)
        ) AS t(user_id, ordered_at, line_amount, quantity)
    """)
    conn.exec_driver_sql("""
        CREATE VIEW rendered_query_1.mf_time_spine AS
        SELECT d::DATE AS ds
        FROM generate_series(DATE '2024-01-01', DATE '2024-01-07', INTERVAL 1 DAY) AS t(d)
    """)

client = SqlAlchemyBasedSqlClient(db, SqlEngine.DUCKDB, DuckDbSqlPlanRenderer(), db)
try:
    engine = MetricFlowEngine(semantic_manifest_lookup=SemanticManifestLookup(manifest), sql_client=client)
    answer = engine.query(request)
    table = answer.result_df
    assert table is not None
    assert tuple(table.column_names) == request.group_by_names + request.metric_names
    assert (table.row_count, table.column_count) == (3, 10)
    print(table.column_names)
    for row in table.rows:
        print(row)
    groups = {(r[0], r[1].day): r[3:] for r in table.rows}
    assert groups["east", 2] == (150, 1.5, 60, 4, 3, 2, 3)
    assert groups["west", 2] == (None, None, None, None, None, 1, 0)
    assert groups["east", 3] == (None, None, 40, 1, 1, None, 1)
finally:
    client.close()
```

**PowerShell 直接运行。** 在 `vendor/metricflow` 下执行。命令只读取本地文档中的第一个 Python 代码块，方便验证。需要下断点时，用临时文件方式更直观。

```powershell
$chapter = Get-Content -LiteralPath '源码学习/execution-plan/execution.md' -Raw -Encoding UTF8
$lab = ($chapter -split '```python\r?\n', 2)[1] -split '\r?\n```', 2
$lab[0] | hatch run dev-env:python -
```

### 先手算，再核对三行

下表略去恒为 True 的 VIP 标记，把打印的日期缩写成月日。`NULL` 对应 Python 的 `None`。

| 地区 | 日期 | 指数 | 比率 | 收入 | 销量 | 明细数 | 注册数 | 日历明细数 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| east | 01-02 | 150 | 1.5 | 60 | 4 | 3 | 2 | 3 |
| west | 01-02 | NULL | NULL | NULL | NULL | NULL | 1 | 0 |
| east | 01-03 | NULL | NULL | 40 | 1 | 1 | NULL | 1 |

1. **东区 2 日。** 非 VIP 用户 4 的金额 99 被过滤。用户 1 有两条明细，用户 2 有一条。`order_lines` 得 3，`units_sold` 得 4。比率用明细数 3 除以注册数 2，指数是 1.5 × 100。
2. **西区 2 日。** 只有注册，顶层 [FULL OUTER JOIN](../case-10.sql#L159) 仍能留住这一组。普通明细数缺失，日历明细数在 [最外层](../case-10.sql#L141) 被补成 0。只有日历行、缺少地区和 VIP 的日期则可能被 [过滤](../case-10.sql#L321)，所以七天没有自动变成每个地区七行。
3. **东区 3 日。** 用户 1 在注册次日下单。当天可以从用户维度取得地区和 VIP，但这一天没有注册聚合行，分母为 `NULL`。比率与指数都为 `NULL`。这个样本覆盖分母缺失，尚未覆盖“有一行且分母恰好为 0”。原单测另外 [检查了保护表达式](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L307)。

本次对照 `answer.sql` 与 [原文](../case-10.sql#L66)，两者同为 337 行，去掉文件末尾换行后只在第 66 行有差异。PostgreSQL 使用 `DOUBLE PRECISION`，DuckDB 使用 `DOUBLE`。这说明 [第 6 篇的方言渲染](../sql-renderer/README.md) 位于提交语句之前。换用 DuckDB 重新规划并渲染，不能据此声称 PostgreSQL 也跑出了这些行。

## 2. 执行器里还有一次 DFS

[`query()` 第 548 行](../../metricflow/engine/metricflow_engine.py#L548) 调用 `_create_execution_plan`，在内部得到 `explain_result`。和原单测请求相同的字段会再次经过整套规划流程。它没有接收先前 `explain()` 的返回值。到 [第 551 行](../../metricflow/engine/metricflow_engine.py#L551)，引擎检查 `len(execution_plan.tasks) == 1`，再把完整计划传给 [`SequentialPlanExecutor`](../../metricflow/execution/executor.py#L49)。

```mermaid
flowchart TD
    Q["query 得到执行计划"] --> A["execute_plan<br/>初始化 ExecutionResults"]
    A --> B["从 sink_nodes 取 rsq_0"]
    B --> C["_execute_dfs<br/>还有未检查的前置任务吗？"]
    C -. "如有父任务，先递归" .-> P["父任务完成后检查错误"]
    P -. "有错误" .-> E["提前返回，不运行当前任务"]
    P -. "无错误" .-> C
    C -->|"本例没有父任务"| T["current_task.execute()"]
    T --> SQL["sql_client.query · 一次报表查询"]
    SQL --> TAB["MetricFlowDataTable · 3 行 10 列"]
    TAB --> R["TaskExecutionResult 写入 rsq_0"]
    R --> G["引擎按 task_id 取结果"]
    G --> H["MetricFlowQueryResult.result_df"]
```

把 [第 52–89 行](../../metricflow/execution/executor.py#L52) 中的调试日志和计时略去，核心逻辑如下。参数 `current_task` 属于执行图，它的 `parent_nodes` 只会装前置任务。

```python
for parent_node in current_task.parent_nodes:
    self._execute_dfs(parent_node, results)
    if results.contains_task_errors:
        return

result = current_task.execute()
results.add_result(current_task.task_id, result)
```

[第 2 篇](../dataflow-plan-dfs/README.md) 遍历指标依赖，每个新节点可以生成一整条数据流分支。这里遍历的是任务依赖。[执行器第 86 行](../../metricflow/execution/executor.py#L86) 取到唯一的 `rsq_0`，第 57 行看到空的父任务元组，直接到第 65 行。一次报表查询就覆盖了 SQL 里的四个 CTE。观察到的 DFS 深度只有一层。

如果只想验证这个调度器，仓库已有更小的 [`test_read_sql_task`](../../tests_metricflow/execution/test_tasks.py#L21)，它直接构造 `SELECT 1 AS foo` 的任务，跳过前面的指标规划过程。

## 3. 表格在什么时候真正出现？

[读取任务第 140 行](../../metricflow/execution/execution_plan.py#L140) 的 `self.sql_client.query(...)` 是从计划走向数据库客户端的边界。先前渲染得到的文本和参数在这里汇合。

```python
df = self.sql_client.query(
    sql_statement.sql,
    sql_bind_parameter_set=sql_statement.bind_parameter_set,
)
```

本实验使用仓库的 [`SqlAlchemyBasedSqlClient.query`](../../tests_metricflow/fixtures/sql_clients/sqlalchemy_client.py#L126)。它先检查绑定参数，再在 [第 156 行](../../tests_metricflow/fixtures/sql_clients/sqlalchemy_client.py#L156) 通过 SQLAlchemy 提交 SELECT。`fetchall()` 取到行，`result.keys()` 给出列名，随后交给 [`MetricFlowDataTable.create_from_rows`](../../metricflow/data_table/mf_table.py#L186) 构造内存表。这里的 `df` 类型为 `MetricFlowDataTable`。

在 [任务第 144 行](../../metricflow/execution/execution_plan.py#L144)，本例 `display_columns=()`，直接保留客户端返回的表。如果有待调整的显示列，代码会用原来的行和更新后的列类型描述构建新表。最后 [第 154 行](../../metricflow/execution/execution_plan.py#L154) 生成 `TaskExecutionResult`，其中含开始和结束时间、SQL、参数、表以及默认空的 `errors`。

| 断点 | 调试控制台表达式 | 对照实验的结果 |
| --- | --- | --- |
| [Engine 第 557 行](../../metricflow/engine/metricflow_engine.py#L557) | `len(execution_plan.tasks), task.parent_nodes` | `(1, ())` |
| [任务第 140 行](../../metricflow/execution/execution_plan.py#L140) | `self.task_id.id_str, sql_statement.bind_parameter_set.param_items` | `('rsq_0', ())` |
| [执行器第 66 行](../../metricflow/execution/executor.py#L66) | `result.df.row_count, result.df.column_count, len(results.all_results())` | `(3, 10, 0)`，任务已返回，这一行还未登记 |
| [执行器第 89 行](../../metricflow/execution/executor.py#L89) | `[k.id_str for k in results.all_results()]` | `['rsq_0']`，当前任务的结果已登记 |
| [Engine 第 568 行](../../metricflow/engine/metricflow_engine.py#L568) | `task_execution_result.errors, task_execution_result.df.rows[0][3:5]` | `((), (150.0, 1.5))` |

**为什么在任务中有 `df` 了，引擎还要再查一次？** [`ExecutionResults`](../../metricflow/execution/executor.py#L16) 用 `task_id` 标识每项结果。执行器汇总完计划内结果，Engine 在 [第 563 行](../../metricflow/engine/metricflow_engine.py#L563) 取回本次任务对应的项。它只读内存字典，数据库查询次数仍是一次。最后的 [`MetricFlowQueryResult`](../../metricflow/engine/metricflow_engine.py#L267) 带出 `query_spec`、`dataflow_plan`、`sql`、`result_df`、`result_table`。本实验 `result_table` 为 `None`。

## 4. 出错时看哪一层？

下面是源码中的分支分析，前面的成功实验没有触发这些情况。先分清“任务返回了包含错误的结果”和“任务中途抛出了异常”。

```mermaid
flowchart TD
    A["current_task.execute()"] -->|"正常返回对象"| B["results.add_result(task_id, result)"]
    B --> C{"errors 是否非空"}
    C -->|"否"| D["按 task_id 取出表格"]
    C -->|"是"| E["Engine 抛出 ExecutionException"]
    A -->|"直接抛异常"| F["跳过 add_result"]
    F --> G["执行 finally 记录日志<br/>异常向调用方传播"]
```

- **结果里有错误。** [`contains_task_errors`](../../metricflow/execution/executor.py#L29) 检查已经登记的结果。若父任务报错，递归返回后 [停止当前分支](../../metricflow/execution/executor.py#L59)。在本例的单任务入口，Engine 若看到已有错误，会在 [第 561 行](../../metricflow/engine/metricflow_engine.py#L561) 抛出 `ExecutionException`。
- **客户端直接抛异常。** 这份 SQLAlchemy 测试客户端在 [参数非空时](../../tests_metricflow/fixtures/sql_clients/sqlalchemy_client.py#L138) 会抛出 `SqlBindParametersNotSupportedError`，遇到 [SQLAlchemyError](../../tests_metricflow/fixtures/sql_clients/sqlalchemy_client.py#L171) 则记录后重新抛出。读取任务没有吞掉它们。执行器的 [`try/finally`](../../metricflow/execution/executor.py#L64) 负责日志，未能返回结果时不会执行 `add_result`，也不会把任意异常自动塞进 `TaskExecutionResult.errors`。
- **计划本身不满足限制。** Engine 在 [执行前](../../metricflow/engine/metricflow_engine.py#L551) 就会拒绝多个任务。当前单测和对照实验都没有走多任务路径。执行器有递归逻辑这一点，不足以推断这个 Engine 入口支持任意多任务图。

[回看执行步骤](./index.html#8) · [回到第 7 篇](./README.md) · [重新看三条学习线索](../index.html)
