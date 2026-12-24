# 第 6 篇 · 42 个 SQL 节点如何写成 337 行 SQL？

[七篇总览](../README.md) · [上一篇 · SQL 优化](../sql-optimization/README.md) · [逐步回放](./index.html#0) · [表达式和参数详解](./expressions.md) · [下一篇 · 执行任务](../execution-plan/README.md)

先在 [case 10 的 SQL 第 135 行](../case-10.sql#L135) 找到 `MAX(subq_27.signup_index)`。再往下读，[第 148 行](../case-10.sql#L148) 才出现 `orders_per_signup * 100 AS signup_index`，[第 156 行](../case-10.sql#L156) 更晚才读出比率。**为什么调用者还没展开子查询，就能提前写出它要读的列名？**

[第 3 篇](../dataflow-to-sql/README.md) 已经建立了输入与输出列之间的联系，[第 4 篇](../cte-branches/README.md) 把比率放进共享的 `cm_9_cte`，第 5 篇优化后顶层仍能通过 `subq_27` 取指数、通过 `subq_28` 取比率。渲染器拿到的是一份列名、别名和连接方式都已经确定的计划。它可以先写顶层的十列，等递归得到子查询文本，再把整段 `FROM` 接到后面。

本文用 MetricFlow 提交 `2fe7b184e` 单独运行 [原单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)。下方 SQL 行号均指 [含注释的完整 SQL](../case-10.sql)。编号可用于对照这次运行，换版本时优先按列名和 CTE 名定位。

## 1. 看清第 107 行接收什么、交出什么

从 [`DataflowToExecutionPlanConverter`](../../metricflow/execution/dataflow_to_execution.py#L104) 的三行开始。调用栈早已进入了执行计划转换器。前面几篇跟随第 106 行进入 SQL 结构转换与优化，现在回到同一个方法。

```python
convert_to_sql_plan_result = self._convert_to_sql_plan(node)  # 106，已有 SqlPlan
render_sql_result = self._render_sql(convert_to_sql_plan_result)  # 107，本篇
# 108 起，构造 ExecutionPlan 和任务，详见第 7 篇
```

| 对象 | 本例实测 | 本篇关心的内容 |
| --- | --- | --- |
| `node` | `wrd_1` | 数据流写出节点，进入第 106 行时的输入 |
| `convert_to_sql_plan_result.sql_plan` | `sqp_0`，根 `ss_449` | 优化后的 24 个 SELECT、4 个 CTE 定义和 14 个表引用 |
| `self._sql_plan_renderer` | `PostgresSQLSqlPlanRenderer` | 复用通用的 SELECT 拼装流程，持有 PostgreSQL 表达式渲染器 |
| `render_sql_result` | `SqlPlanRenderResult` | `sql` 是 337 行文本，`bind_parameter_set.param_items` 是空元组 |

[第 101 行](../../metricflow/execution/dataflow_to_execution.py#L101) 只把 `sql_plan` 传给渲染器。此处既不重新读取指标 YAML，也不再用 `InstanceSet` 决定列序。引擎先从 [SQL 客户端取得渲染器](../../metricflow/engine/metricflow_engine.py#L689)，[单测里的 `parse_one(..., read="postgres")`](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L292) 是稍后的校验步骤。

```mermaid
flowchart TD
    A["wrd_1 的执行计划转换器"] --> B["第 106 行返回 sqp_0"]
    B --> C["第 107 行 · render_sql_plan"]
    C --> D["ss_449.accept(renderer)"]
    D --> E["SQL 结构分支<br/>WITH、FROM、JOIN"]
    D --> F["表达式分支<br/>列、条件、分组、排序"]
    E --> G["子查询的文本和绑定参数"]
    F --> H["表达式的文本和绑定参数"]
    G --> I["按子句顺序拼接，合并参数"]
    H --> I
    I --> J["第 108 行收到 SqlPlanRenderResult"]
    J --> K["第 7 篇 · 创建 rsq_0"]
```

## 2. 跟到第一层 SELECT

[`render_sql_plan`](../../metricflow/sql/render/sql_plan_renderer.py#L54) 取 `sql_query_plan.render_node`，经 [`_render_node`](../../metricflow/sql/render/sql_plan_renderer.py#L51) 调用 `node.accept(self)`。[`SqlSelectStatementNode.accept`](../../metricflow/sql/sql_select_node.py#L142) 再把自己传给 `visitor.visit_select_statement_node(self)`。这时 `visitor` 是渲染器，`node` 是 `ss_449`。

这里与第 3 篇都用 Visitor。第 3 篇访问数据流操作，返回带语义实例与 SQL 结构的 `SqlDataSet`。本篇访问已经优化过的 SQL 结构，向上一层返回文本和参数。两次递归的输入、产物完全不同。

以下是 [第 364–382 行](../../metricflow/sql/render/sql_plan_renderer.py#L364) 的核心逻辑，变量名略作缩短。**每个 SELECT 都走这九步**。参数在当前层合并后，继续随结果传回调用者。

```python
parts = [
    self._render_description_section(node.description),
    self._render_cte_sections(node.cte_sources),
    self._render_select_columns_section(node.select_columns, len(node.parent_nodes), node.distinct),
    self._render_from_section(node.from_source, node.from_source_alias),
    self._render_joins_section(node.join_descs),
    self._render_where(node.where),
    self._render_group_by_section(node.group_bys),
    self._render_order_by_section(node.order_bys),
    self._render_limit_section(node.limit),
]
valid = tuple(part for part in parts if part is not None)
return SqlPlanRenderResult(
    sql="\n".join(part.sql for part in valid),
    bind_parameter_set=SqlBindParameterSet.merge_iterable(part.bind_parameter_set for part in valid),
)
```

列表从左到右求值。执行到 `_render_cte_sections` 时，根的投影尚未渲染。它要等四个定义全部返回，才能继续到 `_render_select_columns_section`。在 `FROM` 和 `JOIN` 处也会暂停当前层，进入下一层 SELECT。

### 三种顺序为什么不一样？

| 你在看什么 | 本例中的顺序 | 原因 |
| --- | --- | --- |
| [根的 `parent_nodes`](../../metricflow/sql/sql_select_node.py#L109) | `ss_427, ss_437, ss_440, ss_441, ss_448`，再是 `cte_16…cte_19` | 构造时先保存 FROM，再保存四个 JOIN 右侧，最后加 CTE 定义 |
| [进入渲染方法](./index.html#1) | `ss_449 → cte_16 → ss_428 → tfc_82`，之后才到第二个定义 | SELECT 渲染器显式先处理 `cte_sources`，随后才处理 FROM、JOIN |
| [子结果返回](./index.html#2) | `tfc_82 → ss_428 → cte_16`，根 `ss_449` 最后返回 | 表名先可用，才拼出子查询和带括号的定义。最终文本却是 `WITH … AS (` 在前、表名在后 |

这也解释了第一段 SQL 的形状。[`visit_cte_node`](../../metricflow/sql/render/sql_plan_renderer.py#L112) 先准备 `sma_10001_cte AS (`，再递归访问 `ss_428`，缩进它的 SQL 并补右括号。`ss_428` 的 [第 14 行表名](../case-10.sql#L14) 最先作为叶节点的文本返回，[第 4 行的定义](../case-10.sql#L4) 要等子查询返回才完整。这里谈的是 Python 拼装字符串的过程，数据库如何调度计算要另看数据库的执行计划。

## 3. 跟踪比率，先定义一次，再从两处读取

[`_render_cte_sections`](../../metricflow/sql/render/sql_plan_renderer.py#L125) 按 `cte_sources` 的现有顺序调用 `visit_cte_node`，把四份结果拼在同一个 `WITH` 后面。下表的 SQL 行号包括各自的左右括号，省略定义间的空行。

| 顺序 | CTE 节点 → 定义的 SELECT | 对照完整 SQL | 此处的输入 |
| --- | --- | --- | --- |
| 1 | `cte_16 → ss_428` | [4–15，订单](../case-10.sql#L4) | 读取 `order_detail`，按下单时间生成日期 |
| 2 | `cte_17 → ss_429` | [17–29，用户](../case-10.sql#L17) | 读取 `user`，按注册时间生成日期 |
| 3 | `cte_18 → ss_431` | [31–58，注册数](../case-10.sql#L31) | 引用用户 CTE，过滤后分组求和 |
| 4 | `cte_19 → ss_436` | [60–129，比率](../case-10.sql#L60) | 用订单与用户构造分子，再和注册数对齐 |

进入第四个定义时，先在 `ss_436` 里把比率写成 [第 66 行](../case-10.sql#L66) 的除法表达式。等 `ss_435` 返回后，才有了 [第 67–128 行](../case-10.sql#L67) 提供分子和分母的完整 FROM 子查询。分母为零时的 `NULLIF` 和两侧的 `DOUBLE PRECISION` 来自 [表达式渲染器](./expressions.md)。

根的四个 CTE 定义全部完成后，主查询开始用到比率。以下实线表示本次渲染向下访问的对象，虚线表示 SQL 里按名字引用，虚线不会触发回到定义的递归。

```mermaid
flowchart TD
    R["ss_449 · 主查询"] -->|"WITH 中的第四项"| C["cte_19"]
    C --> D["ss_436 · 定义 orders_per_signup"]
    D --> J["ss_435 · 组合明细数和注册数"]
    R -->|"FROM"| I["ss_427 · 比率乘 100"]
    I --> X["ss_426"]
    X --> A["tfc_88 · cm_9_cte"]
    R -->|"第一个 JOIN"| Y["ss_437 · 直接取比率"]
    Y --> B["tfc_89 · cm_9_cte"]
    A -.->|"引用名字"| C
    B -.->|"引用名字"| C
```

最关键的分派发生在 [`visit_table_node`](../../metricflow/sql/render/sql_plan_renderer.py#L384)。给它 `tfc_88` 或 `tfc_89`，它都只取 `node.sql_table.sql`，得到字符串 `cm_9_cte`。两个表引用分别落在 [第 156 行](../case-10.sql#L156) 和 [第 166 行](../case-10.sql#L166)。因此 [指数](./index.html#6) 和 [直接展示的比率](./index.html#7) 可以同时出现，整条 SQL 只需要一份比率定义。

### 42 个计划节点为什么只看到 24 次 `_render_node`？

若只在 [第 52 行](../../metricflow/sql/render/sql_plan_renderer.py#L52) 计数，会漏掉直接调用 `accept` 或 `visit_*` 的入口。一次独立运行的记录如下。

| 入口 | 次数 | 实际走法 |
| --- | ---: | --- |
| `visit_select_statement_node` | 24 | 含顶层和四份定义内部的 SELECT |
| `visit_cte_node` | 4 | [按定义顺序直接调用](../../metricflow/sql/render/sql_plan_renderer.py#L140)，定义体由 `node.select_statement.accept(self)` 进入 |
| `visit_table_node` | 14 | 3 次物理表、11 次 CTE 名称引用。FROM 读表时 [直接调用 `accept`](../../metricflow/sql/render/sql_plan_renderer.py#L219) |
| `_render_node` | 24 | 根 1 次、FROM 子查询 14 次、JOIN 右侧 9 次。这里与 SELECT 次数恰好相同，统计口径不同 |

前三行加起来才是 42 次计划节点访问。最后一行是入口调用统计，不再叠加。[表达式树](./expressions.md) 里的列引用和函数也走 Visitor，另行计数。

## 4. 把主查询的五路输入放回文件

[第 131–141 行](../case-10.sql#L131) 是根的十个输出列。`_render_select_columns_section` 按 `node.select_columns` 逐个渲染，用户要求的 `INPUT_ORDER` 已经在 [第 3 篇写出节点转换时](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L868) 应用。接下来 [第 368 行](../../metricflow/sql/render/sql_plan_renderer.py#L368) 处理第一路，[第 369 行](../../metricflow/sql/render/sql_plan_renderer.py#L369) 处理其他四路。

| 根的输入 | SQL 节点和别名 | 在最终 SQL 找什么 |
| --- | --- | --- |
| FROM · 指数 | `ss_427 → subq_27` | [142–158](../case-10.sql#L142)，读取比率并乘 100 |
| JOIN 1 · 比率 | `ss_437 → subq_28` | [159–175](../case-10.sql#L159)，直接读比率，再按三个分组键连接 |
| JOIN 2 · 三个订单指标 | `ss_440 → subq_38` | [176–228](../case-10.sql#L176)，第 2 篇合并的收入、销量、明细数现在同处一段子查询 |
| JOIN 3 · 注册数 | `ss_441 → subq_39` | [229–245](../case-10.sql#L229)，复用 `cm_8_cte` |
| JOIN 4 · 日历明细数 | `ss_448 → subq_57` | [246–331](../case-10.sql#L246)，带时间脊、二次过滤和补零 |

[`_render_from_section`](../../metricflow/sql/render/sql_plan_renderer.py#L218) 遇到表就用表名和别名，遇到子查询就递归取得文本，再加上 `FROM (`、缩进、右括号和别名。[`_render_joins_section`](../../metricflow/sql/render/sql_plan_renderer.py#L255) 每次先拿右侧 SQL，再渲染 ON 表达式，最后把连接类型、右侧和条件写成一个片段。四路共用一次 JOIN 子句生成调用。顶层的 `FULL OUTER JOIN` 和日历内部的 `LEFT OUTER JOIN` 由输入节点的 `join_type` 决定。

**根的 WHERE 为什么为空？** 这次地区与 VIP 条件已经在各条输入分支中，例如 [注册分支第 53 行](../case-10.sql#L53)、[订单分支第 215 行](../case-10.sql#L215) 与 [日历分支第 321 行](../case-10.sql#L321)。根不重复加过滤。查看根的 `where` 无法判断子查询是否做过过滤。

[GROUP BY](../../metricflow/sql/render/sql_plan_renderer.py#L299) 渲染三个分组表达式，[ORDER BY](../../metricflow/sql/render/sql_plan_renderer.py#L343) 在 `desc=True` 的项后加 `DESC`，随后 [LIMIT](../../metricflow/sql/render/sql_plan_renderer.py#L352) 写入上限。对照 [最后六行](../case-10.sql#L332)，分组键先写日期，输出列却先写地区。输出列序、分组表达式顺序、结果行排序分别由三个字段控制。

## 5. 用三个断点复原整条 SQL

打开 [单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)，在 MetricFlow 子模块根目录运行，调试时选择同一个 Hatch 环境。

```powershell
hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

**断点 A，渲染开始前。** 在 [`sql_plan_renderer.py` 第 56 行](../../metricflow/sql/render/sql_plan_renderer.py#L56) 查看三个对象与根的直接父节点。先记住下面列表最末的四项。

```python
root = sql_query_plan.render_node
print(type(self).__name__, sql_query_plan.dag_id.id_str, root.node_id.id_str)
print([p.node_id.id_str for p in root.parent_nodes])
print([cte.cte_alias for cte in root.cte_sources])
```

```text
PostgresSQLSqlPlanRenderer sqp_0 ss_449
['ss_427', 'ss_437', 'ss_440', 'ss_441', 'ss_448', 'cte_16', 'cte_17', 'cte_18', 'cte_19']
['sma_10001_cte', 'sma_10002_cte', 'cm_8_cte', 'cm_9_cte']
```

**断点 B，根的九个槽位。** 在 [第 376 行](../../metricflow/sql/render/sql_plan_renderer.py#L376) 设条件 `node.node_id.id_str == "ss_449"`，这时列表已求值。若调试器在这一行的生成器表达式上反复停留，读取第一次的值即可。用 `split("\n")` 保留 WITH 末尾的空行，统计的区间便能和文件对齐。

```python
print([len(part.sql.split("\n")) if part else 0 for part in render_results])
print([part.sql.splitlines()[0] if part else None for part in render_results])
```

第一行得到 `[3, 127, 11, 17, 173, 0, 4, 1, 1]`。说明 3 行，WITH 连同分隔空行 127 行，主查询投影 11 行、FROM 17 行、JOIN 和 ON 共 173 行，根 WHERE 占 0 行，剩余 6 行分组、排序和限行。相加正好 337 行。改用 `splitlines()` 统计单独的 WITH 段会得到 126，差别在 [生成 WITH 的末尾换行](../../metricflow/sql/render/sql_plan_renderer.py#L143)。

**断点 C，写入任务前。** 在 [`dataflow_to_execution.py` 第 108 行](../../metricflow/execution/dataflow_to_execution.py#L108) 检查两个返回值。

```python
print(len(render_sql_result.sql.splitlines()), render_sql_result.bind_parameter_set.param_items)
print(render_sql_result.sql.splitlines()[-2:])
```

得到 `337 ()` 和 `['ORDER BY metric_time__day, gross_revenue DESC, user__region', 'LIMIT 20']`。此刻整条查询已经可以打印。下一行才开始创建 [第 7 篇的任务](../execution-plan/README.md)。若想知道名字前的表别名为何有时消失、分母如何防止除零、空参数集合为何仍要返回，继续看 [表达式和参数详解](./expressions.md)。
