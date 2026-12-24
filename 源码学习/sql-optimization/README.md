# 第 5 篇 · O5 怎样把 77 个 SQL 节点缩成 42 个？

[系列总览](../README.md) · [上一站，公共分支与 CTE](../cte-branches/README.md) · [逐步回放](./index.html#0) · [逐行看重写规则](./rewrites.md) · [下一站，SQL 渲染](../sql-renderer/README.md)

[case 10](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) 要在同一张报表里看到注册数 `user_signups`、每次注册对应的订单明细数 `orders_per_signup`，以及把这个比率放大 100 倍的 `signup_index`。现在打开 [这次运行的 SQL](../case-10.sql)，搜索 `cm_8_cte AS`。从读用户数据、筛选到聚合、计算，注释列了七步，为什么只用了两层 `SELECT`？而在紧接着的 `cm_9_cte` 中，为什么对齐分子分母后还要留一层做除法？

关键在于**能否把外层读到的列，安全地换成内层定义该列的表达式**。为回答这个问题，先跟踪优化器收到的完整图，再放大这两个局部。本文数据取自 MetricFlow `2fe7b184e` 的单次独立运行，节点号和 `subq_*` 便于对照断点。重跑时优先对照指标、列名和依赖关系。

## 1. 第五篇其实还在第三篇的函数里

[第二篇](../dataflow-plan-dfs/README.md) 的 `SOURCE_SCAN` 已把顶层收入、销量和明细数合成一支，顶层输入从七路变为五路。此时有 48 个不同的**数据流操作节点**。[第三篇](../dataflow-to-sql/README.md) 的 Visitor 把这些操作翻译成 SQL 结构。[第四篇](../cte-branches/README.md) 解释了其中四个公共分支怎样成为 `WITH` 定义。

本篇从 [`convert_using_specifics` 第 253 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L253) 接手。外层 `SELECT` 已带上四个 `cte_sources`，`sql_node` 指向它。接下来优化器的输入和返回值都是 `SqlPlanNode`，最后才把返回的根装进 `SqlPlan`。

```mermaid
flowchart TD
    A["dfpo_0 · 48 个数据流节点"] --> B["递归转换，附上 4 个 CTE 定义"]
    B --> C["sql_node · 77 个 SQL 节点"]
    C --> D["① 从最终列反推每层需要的列<br/>77 个节点"]
    D --> E["② 从内层向外层重写子查询<br/>42 个节点"]
    E --> F["③ 按当前 SELECT 的数据来源简化列引用<br/>42 个节点"]
    F --> G["SqlPlan · sqp_0<br/>render_node 指向新根"]
    G --> H["下一篇 · Renderer 输出 SQL 及绑定参数"]
```

### O5 是怎么选到这三个优化器的？

- [单测第 287–288 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L287) 分别指定 `INPUT_ORDER` 和 `O5`。前者决定报表列的先后，后者决定可用的 SQL 优化手段。
- [`options_for_level`](../../metricflow/sql/optimizer/optimization_levels.py#L60) 给 O4 和 O5 配置了相同的三个优化器。O5 额外设置 `allow_cte=True`，所以 [选公共分支](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L129) 发生在三个优化器运行之前。
- [`convert_to_sql_plan`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L95) 支持在较高等级出错时尝试降级。这里首轮 O5 成功，`use_column_alias_in_group_by=False`，没有经过按分组别名再重写的 [额外分支](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L895)。

本例没有建表和延后绑定输出值的步骤。删除日志及这些条件分支后，[第 253–280 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L253) 的核心调用只剩几行。

```python
sql_node = data_set.sql_node
for optimizer in optimizers:
    sql_node = optimizer.optimize(sql_node)

return ConvertToSqlPlanResult(
    instance_set=data_set.instance_set,
    sql_plan=SqlPlan(render_node=sql_node, plan_id=sql_query_plan_id),
    display_columns=(),
)
```

这里一直保留 `data_set.instance_set`。后面三次改写都要让根节点继续提供上游约定的十列，否则同一个语义结果就会和 SQL 输出错位。

## 2. 观察四次快照，先看懂两个计数

[打开回放](./index.html#0)。每次都从当下的 `sql_node` 出发，沿 [`parent_nodes`](../../metricflow/sql/sql_select_node.py#L109) 访问 FROM、JOIN 右侧和本层的 CTE 定义，按对象身份去重。列中的表达式树另有自己的节点，这里只统计 SQL 结构。

| 在 `dataflow_to_sql.py` 观察 | SQL 节点 | 其中 SELECT | CTE 定义 | 表引用 | 各层选列项合计 | 最外层列数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 进入循环 | 77 | 59 | 4 | 14 | 980 | 10 |
| ① 列裁剪结束 | 77 | 59 | 4 | 14 | 254 | 10 |
| ② 子查询重写结束 | 42 | 24 | 4 | 14 | 108 | 10 |
| ③ 表别名简化结束 | 42 | 24 | 4 | 14 | 108 | 10 |

**为什么第一步仍有 77 个节点？** 一个 `SELECT` 选 48 列和选 6 列，在图里都占一个节点。要看裁剪效果，需把每个 `SELECT` 的 `len(select_columns)` 加起来。同一个列名经过三层投影就计三次。14 个表引用里也包括按名称读取 CTE 的位置，实际 SQL 仍然只访问 [三张源表](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294)。

**35 个消失的节点去了哪里？** 全是 `SELECT`。按外层查询和四个 CTE 的定义范围分别统计，就能对上 59 − 24。这里的“主查询”包含各路 FROM 和 JOIN 的子查询，遇到 CTE 引用按表读取，定义另计。

| 区域 | 裁剪前选列项 | 裁剪后选列项 | 重写前后 SELECT 数 | 减少 |
| --- | ---: | ---: | ---: | ---: |
| 主查询 | 509 | 151 | 35 → 15 | 20 |
| `sma_10001_cte` 订单 | 85 | 12 | 2 → 1 | 1 |
| `sma_10002_cte` 用户 | 67 | 14 | 2 → 1 | 1 |
| `cm_8_cte` 注册数 | 98 | 28 | 7 → 2 | 5 |
| `cm_9_cte` 比率 | 221 | 49 | 13 → 5 | 8 |

这些数字描述的是构造出的 SQL 结构。这个测试使用 `explain()`，没有数据库执行耗时或扫描行数可供比较。

## 3. 第一遍，把每一列的用途追到来源

[`SqlColumnPrunerOptimizer.optimize`](../../metricflow/sql/optimizer/column_pruning/column_pruner.py#L118) 内部要先后做三件事。

1. 从最外层最近的 `SELECT` 取得十个必须交付的列名。遍历图，记录 [每个 SELECT 可见的 CTE 定义](../../metricflow/sql/optimizer/column_pruning/cte_mapping_lookup_builder.py#L70)。
2. [根据当前层需要的表达式](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L145) 反查源列。除了保留的 SELECT 列，`ON`、`WHERE`、`GROUP BY`、`ORDER BY` 都可能引用输入列。读到 CTE 表名时，同样把需求 [传回定义](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L134)。
3. 需求收集完成，[按旧列序筛选并重建 SELECT](../../metricflow/sql/optimizer/column_pruning/column_pruner.py#L72)。先收集再重建，才能照顾共享同一 CTE 的多个调用方。

### 一张订单 CTE 要照顾三批读者

订单 CTE 原来能提供多种时间粒度、实体、维度和指标输入，最外层有 48 项。三个读取它的地方各有用途。下表把每处都需要的 `metric_time__day` 和 `user` 单独提出来，列出其余需求。

| 调用方 | 除日期和用户键外还要什么 | 该处需要几项 |
| --- | --- | ---: |
| 比率的分子 | `__order_lines` | 3 |
| 顶层收入、销量和明细数 | `__gross_revenue`、`__units_sold`、`__order_lines` | 5 |
| 补日期的明细数 | `__calendar_order_lines` | 3 |

最终定义保留这三批需求的**并集，共 6 项**。`user` 不在报表列中，却要用于关联用户表取地区和 VIP。`metric_time__week` 本例既不输出，也没有参与筛选、关联、分组或排序，可以删掉。

```mermaid
flowchart LR
    R["比率分子 · 3 项"] --> U["按别名取并集"]
    G["收入、销量、明细数 · 5 项"] --> U
    C["补日期的明细数 · 3 项"] --> U
    U --> D["sma_10001_cte<br/>48 项缩到 6 项"]
    D --> S["源 SELECT<br/>保留 ordered_on__day 等 6 项"]
```

这里箭头表示**列需求向上游传递**。在 [回放第 1 步](./index.html#1) 取消“补日期”就能看到哪一列失去用途。再取消“比率分子”，总数会再减少吗？顶层明细数也用到了 `__order_lines`，所以不会。

## 4. 第二遍，沿着分母、比率和指数看能合到哪里

[`SqlRewritingSubQueryReducerVisitor`](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L635) 对每个 SELECT 先处理上游，再决定如何处理当前层。读代码时 `node.from_source` 是 SQL 里嵌套的内层查询，变量名里的 `parent` 也是这层输入。当前层有 JOIN 就进入专门的连接重写，否则检查能否与 FROM 中的内层查询合为一层。

### 4.1 注册数从七层缩成两层

[第 2 步](./index.html#2) 的七个矩形代表 `cm_8_cte` 内的七个 SELECT，按数据流方向读。日期限制与地区、VIP 过滤分别留在两层。

```mermaid
flowchart TD
    A["① 读用户 CTE"] --> B["② 限注册日期"]
    B --> C["③ 选列，得到 user_signups"]
    C --> D["④ 过滤地区和 VIP"]
    D --> E["⑤ 选出聚合输入"]
    E --> F["⑥ 按三项分组求和"]
    F --> G["⑦ 输出 user_signups"]
    C -.-> X["合并①②③ · 仍输出 4 列<br/>日期限制留在这一层"]
    G -.-> Y["合并④⑤⑥⑦ · 仍输出 4 列<br/>WHERE 后做 SUM 和 GROUP BY"]
    X --> Y
```

为什么 ⑥ 和 ⑦ 能合？⑦ 只从 ⑥ 取列并赋予最终列名。优化器建立 [列引用到表达式的映射](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L390)，将 ⑦ 的 `subq_23.__user_signups` 替换为已重写好的聚合表达式 `SUM(subq_20.user_signups)`，保留输出名 `user_signups`。下一遍再决定要不要渲染 `subq_20.`。

为什么 ③ 和 ④ 之间还留着一层？④ 的 WHERE 含字符串表达式，当前版本的 [可重写性检查](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L239) 会停下。它仍允许上面只读列的其他层与 ④ 合并。这就得到开头看到的七段注释、两层 SELECT。

### 4.2 同一条比率分支，两个不同的判断

- **[第 3 步，把简单的右侧子查询展开](./index.html#3)。** 对齐订单明细数与注册数时，右侧 `subq_24` 只从 `cm_8_cte` 选出四列，可以直接读该 CTE。[JOIN 重写](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L530) 连带更新 `ON` 与列引用，`MAX(subq_24.user_signups)` 变成 `MAX(cm_8_cte.user_signups)`，对齐两路数据的 `FULL OUTER JOIN` 仍在。
- **[第 4 步，保留单独的除法层](./index.html#4)。** 对齐结果 `subq_25` 带三项分组。再往外一层计算 `orders_per_signup`，包含 `SqlRatioComputationExpression`。此时 [第 317–320 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L317) 要求外层只读列，除法不满足。因此分子、分母在内层各自对齐，外层继续做比率。
- 同一个比率供 `signup_index` 使用时，`orders_per_signup * 100` 存在 `SqlStringExpression` 里。[第 241 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L241) 也会保留这里的边界。具体返回原因和调试方法见 [重写细节](./rewrites.md)。

### 4.3 顶层三项分组为什么没有改变输出顺序？

[第 5 步](./index.html#5) 对照最外三层。组合层先给出“日期、地区、VIP”，[写出层](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L868) 依据 `INPUT_ORDER` 已把十列排成用户要求的顺序，优化器按这个外层列表逐项替换表达式。

```text
重写前    组合层（五路对齐，三项分组）
            → 排序与限行层（按日、收入降序、地区，限 20 行）
            → 写出层（地区、日期、VIP、七项指标）

重写后    同一个最外层 SELECT
            SELECT    地区、日期、VIP、七项指标
            GROUP BY  日期、地区、VIP 对应的三个表达式
            ORDER BY  metric_time__day, gross_revenue DESC, user__region
            LIMIT     20
```

这三个顺序各有用途。分组决定哪几行归到一起，SELECT 决定用户从左到右看到哪几列，ORDER BY 决定从上到下先看到哪几行。[重写排序表达式时](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L696)，代码找到匹配的输出列，使用其别名，并保留降序标志。`LIMIT 20` 仍作用于整份报表。

## 5. 第三遍，什么地方能省略表别名？

[第 6 步](./index.html#6) 进入 [`SqlTableAliasSimplifierVisitor`](../../metricflow/sql/optimizer/table_alias_simplifier.py#L34)。在没有 JOIN 的当前 SELECT 中，递归重写列、分组、排序和筛选表达式，传入 `should_render_table_alias=False`。有 JOIN 的层保留本层限定名，再继续处理各自的来源。

| 位置 | 简化前 | 简化后 |
| --- | --- | --- |
| 注册数的 SUM | `SUM(subq_20.user_signups)` | `SUM(user_signups)` |
| 比率分母的空值保护 | `NULLIF(subq_25.user_signups, 0)` | `NULLIF(user_signups, 0)` |
| 内层对齐分母，有 JOIN | `MAX(cm_8_cte.user_signups)` | `MAX(cm_8_cte.user_signups)` |
| 单表中名为 `user` 的列 | `sma_10001_cte.user` | `sma_10001_cte.user` |

最后一项来自 [列引用重写的特殊处理](../../metricflow_semantics/sql/sql_exprs.py#L545)，用来规避测试里 `user` 与保留字冲突。表中的 SQL 片段用本例 Renderer 分别渲染相应阶段的表达式，便于比较。优化器改动的是表达式对象上的渲染标记，`FROM (...) subq_25` 的来源别名仍在。

## 6. 怎样在原单测里复核？

在 `vendor/metricflow` 根目录运行，或者在 IDE 单独调试 [原测试](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)。

```powershell
hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

在 [第 258 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258) 的 `for optimizer in optimizers:` 设置断点。这里会停四次，分别对应进入循环、前三次优化返回后重新判断循环。每次在调试控制台执行以下代码，统计结果应与第 2 节一致。

```python
pending = [sql_node]
seen = set()
select_count = 0
column_count = 0
while pending:
    current = pending.pop()
    if id(current) in seen:
        continue
    seen.add(id(current))
    pending.extend(current.parent_nodes)
    if current.as_select_node is not None:
        select_count += 1
        column_count += len(current.select_columns)
print(len(seen), select_count, column_count, len(sql_node.select_columns))
```

```text
77 59 980 10
77 59 254 10
42 24 108 10
42 24 108 10
```

想核对运行的是哪个优化器，在 [第 260 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L260) 看 `type(optimizer).__name__`。此行停三次，当前 `sql_node` 是调用前的输入，单步越过后才是本轮结果。

[交接给 Renderer](./index.html#7) 时已有 24 个 SELECT、4 个 CTE 定义和 14 个表引用。`SqlPlan.render_node` 持有最后的根。[第 6 篇](../sql-renderer/README.md) 将沿着它把 `SqlRatioComputationExpression` 等对象写成完整 SQL。最后用 [原测试的断言](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294) 检查列序、比率、过滤、补零以及排序与限行。测试没有规定必须恰好是 42 个节点，今后优化规则变化时可以用同一套断点重新观察。
