# 从一列 SQL 反查表达式、别名和参数

[返回第 6 篇](./README.md) · [回放比率渲染](./index.html#4) · [完整 SQL](../case-10.sql) · [第 7 篇](../execution-plan/README.md)

在 [原单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L306) 的相邻两行，断言分别搜索 `orders_per_signup * 100` 和 `NULLIF(user_signups, 0)`。它们都在验证指标公式，但来源很不一样。**指数的乘法在 YAML 就已写好，比率的除零处理到渲染时才出现。** 因此要修改或排查这两段 SQL，应该走两条不同的源码路径。

## 1. 计划节点把表达式交给谁？

把 [`_render_select_columns_section`](../../metricflow/sql/render/sql_plan_renderer.py#L149) 的一次迭代停在 [第 169 行](../../metricflow/sql/render/sql_plan_renderer.py#L169)。每个 `SqlSelectColumn` 携带两个关键信息，[`expr` 和 `column_alias`](../../metricflow/sql/sql_plan.py#L117)。前者说明怎么取得值，后者说明调用方将用什么名字读取它。

```python
expr_rendered = self.EXPR_RENDERER.render_sql_expr(select_column.expr)
params = params.merge(expr_rendered.bind_parameter_set)
column_select_str = f"{expr_rendered.sql} AS {select_column.column_alias}"
```

这里先构造带输出别名的候选文本，后面还有一次简化判断。`self` 是 [`PostgresSQLSqlPlanRenderer`](../../metricflow/sql/render/postgres.py#L126)，它把 `EXPR_RENDERER` 指向 [`PostgresSqlExpressionRenderer`](../../metricflow/sql/render/postgres.py#L30)。[`render_sql_expr`](../../metricflow/sql/render/expr_renderer.py#L69) 只有一句 `return sql_expr.accept(self)`。现在 `self` 已经是表达式渲染器，后续究竟进哪个 `visit_*`，由表达式的类型决定。

```mermaid
flowchart TD
    C["一列 · SqlSelectColumn"] --> X["expr.accept(表达式渲染器)"]
    C --> A["column_alias · 输出列名"]
    X --> R["比率 · SqlRatioComputationExpression"]
    X --> S["指数 · SqlStringExpression"]
    X --> F["补零 · SqlAggregateFunctionExpression"]
    R --> N["递归渲染分子、分母，再加 CAST 和 NULLIF"]
    S --> M["直接取已经写好的乘法字符串"]
    F --> P["递归渲染参数，再把函数名和括号加上"]
    N --> E["SqlExpressionRenderResult · 文本和参数"]
    M --> E
    P --> E
    E --> O["在当前 SELECT 决定是否保留 AS"]
    A --> O
```

### 一份 42 节点的计划为什么进入了 322 次 `render_sql_expr`？

在 [第 5 篇](../sql-optimization/README.md) 的最终状态，沿 SQL 计划的 `parent_nodes` 只会找到 SELECT、CTE 和表。现在从 SELECT 的列、关联条件等字段进入另一层表达式树。本次在 [表达式入口](../../metricflow/sql/render/expr_renderer.py#L71) 按直接调用者计数，得到以下记录。

| 谁调用入口 | 次数 | 怎样理解 |
| --- | ---: | --- |
| [SELECT 列](../../metricflow/sql/render/sql_plan_renderer.py#L169) | 108 | 正好等于第 5 篇 24 个 SELECT 的投影列数之和 |
| [ON](../../metricflow/sql/render/sql_plan_renderer.py#L263)、[WHERE](../../metricflow/sql/render/sql_plan_renderer.py#L295)、[GROUP BY](../../metricflow/sql/render/expr_renderer.py#L79)、[ORDER BY](../../metricflow/sql/render/sql_plan_renderer.py#L344) | 9 + 11 + 18 + 3 | 本例顶层有 4 个 JOIN，其他 JOIN 在子查询中 |
| [函数参数](../../metricflow/sql/render/expr_renderer.py#L172)、[比较两侧](../../metricflow/sql/render/expr_renderer.py#L152)、[逻辑子项](../../metricflow/sql/render/expr_renderer.py#L205)、[区间三项](../../metricflow/sql/render/expr_renderer.py#L387)、[日期截取参数](../../metricflow/sql/render/expr_renderer.py#L303)、[比率两侧](../../metricflow/sql/render/expr_renderer.py#L371) | 88 + 38 + 25 + 18 + 2 + 2 | 已经进入表达式，再访问它的输入 |
| 合计 | **322** | 是入口调用次数。重复出现的表达式也计入，不能据此推断独立表达式对象数 |

## 2. 一次比率定义，两处读取，三个不同的列形态

### 2.1 追踪 [SQL 第 66 行](../case-10.sql#L66)

[指标定义](../../custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml) 只给出分子和分母。[第 3 篇中生成的对象](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L651) 用两列引用创建 `SqlRatioComputationExpression`。第 5 篇对单一来源简化了表前缀。本例第四个 CTE 的定义体现在是 `ss_436`，它的 FROM 指向 `ss_435`，别名 `subq_25`。

[比率表达式的 `accept`](../../metricflow_semantics/sql/sql_exprs.py#L1764) 调到 [`visit_ratio_computation_expr`](../../metricflow/sql/render/expr_renderer.py#L365)。以下四行负责构造两边，后面还会合并两边的参数并用除号连接。

```python
rendered_numerator = self.render_sql_expr(node.numerator)
rendered_denominator = self.render_sql_expr(node.denominator)
numerator_sql = f"CAST({rendered_numerator.sql} AS {self.double_data_type})"
denominator_sql = f"CAST(NULLIF({rendered_denominator.sql}, 0) AS {self.double_data_type})"
```

断点设在 [`expr_renderer.py` 第 381 行](../../metricflow/sql/render/expr_renderer.py#L381)，本例只调用一次比率方法。多行的 `return` 可能让调试器在同一行重复停下，统计调用次数时看方法入口。逐项验证。

```python
print(type(self).__name__, self.double_data_type)
print(node.numerator.col_ref.table_alias, node.numerator.should_render_table_alias)
print(rendered_numerator.sql, rendered_denominator.sql)
print(numerator_sql, "/", denominator_sql)
print(bind_parameter_set.param_items)
```

```text
PostgresSqlExpressionRenderer DOUBLE PRECISION
subq_25 False
order_lines user_signups
CAST(order_lines AS DOUBLE PRECISION) / CAST(NULLIF(user_signups, 0) AS DOUBLE PRECISION)
()
```

- 分子和分母仍知道自己属于 `subq_25`，由 `should_render_table_alias=False` 决定只写列名。
- [通用表达式渲染器](../../metricflow/sql/render/expr_renderer.py#L113) 默认用 `DOUBLE`，本例 [PostgreSQL 的属性覆盖](../../metricflow/sql/render/postgres.py#L41) 返回 `DOUBLE PRECISION`。相同的除法算法可以选用不同方言的类型名。
- 先把零分母转成 NULL，再把两边转成浮点类型计算。分母是零时，比率为 NULL。这里没有日历指标的补零逻辑。

最后回到列渲染器，才会在 [这段除法后写出](../../metricflow/sql/render/sql_plan_renderer.py#L173) `AS orders_per_signup`。如果调试时在表达式渲染结果里找不到输出别名，这正符合两层方法的分工。

### 2.2 追踪 [SQL 第 148 行](../case-10.sql#L148)

[`signup_index.yaml`](../../custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml#L5) 的 `expr` 就是 `orders_per_signup * 100`。[转换器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L697) 用这个值构造 `SqlStringExpression`。[`visit_string_expr`](../../metricflow/sql/render/expr_renderer.py#L126) 返回原字符串以及该对象携带的参数。本例没有再解析出乘号的左右子树。公式能用到 `orders_per_signup`，靠的是前面几篇已经提供了这列。

在 [`sql_plan_renderer.py` 第 189 行](../../metricflow/sql/render/sql_plan_renderer.py#L189) 设条件 `select_column.column_alias == "signup_index"`。此时列文本已决定。先记下第一次的输出，再继续到第二次。

```python
print(num_parents, type(select_column.expr).__name__)
print(expr_rendered.sql)
print(column_select_str)
```

| 命中 | 所在 SELECT | `expr` 类型 | 最终列文本 |
| --- | --- | --- | --- |
| 第一次 | `ss_449`，9 个直接父节点 | `SqlAggregateFunctionExpression` | [`MAX(subq_27.signup_index) AS signup_index`](../case-10.sql#L135) |
| 第二次 | `ss_427`，1 个直接父节点 | `SqlStringExpression` | [`orders_per_signup * 100 AS signup_index`](../case-10.sql#L148) |

第一次命中时，读取比率的 `ss_426` 还没开始渲染。第二次返回后才会进入它，写出 `FROM cm_9_cte`。根后来又在 [第 166 行](../case-10.sql#L166) 直接引用同一个比率。这个顺序能同时解释为什么有两个 `signup_index` 和两条 `FROM cm_9_cte`。

## 3. “别名消失了”要分三步检查

下面三处判断都可能使最终 SQL 变短，但各自检查的字段不同。

| 问题 | 看哪段源码 | 实测对照 |
| --- | --- | --- |
| 列前要不要写 `subq_25.`？ | [优化器检查当前 SELECT 有无 JOIN](../../metricflow/sql/optimizer/table_alias_simplifier.py#L36)，随后 [列引用渲染器看标志](../../metricflow/sql/render/expr_renderer.py#L130) | [第 66 行](../case-10.sql#L66) 只写 `order_lines`。而 [第 73 行](../case-10.sql#L73) 保留 `subq_17.order_lines` |
| 列后要不要写 `AS ...`？ | [第 184–187 行](../../metricflow/sql/render/sql_plan_renderer.py#L184) 检查父节点数不超过 1、表达式为直接列引用、来源列名等于输出名 | 同一列 `region` 在 [第 23 行](../case-10.sql#L23) 原名输出，[第 25 行](../case-10.sql#L25) 改名成 `user__region` 就保留 AS |
| 表后要不要重复写别名？ | [`_render_aliased_table_expression`](../../metricflow/sql/render/sql_plan_renderer.py#L199) 比较整段表名与别名 | [第 156 行](../case-10.sql#L156) 名字相同只写一次。物理表在 [第 14 行](../case-10.sql#L14) 有独立别名 `order_detail_src_10000` |

[第 264 行](../case-10.sql#L264) 是一个好用的反例。`subq_53.metric_time__day AS metric_time__day` 看似重复，但 `ss_446` 有时间脊和明细两路输入，`num_parents == 2`。前缀和输出别名都保留。注意这一层检查的是直接父节点数量，根的 9 个父节点还包括 4 个 CTE 定义。

## 4. 同样是 `COALESCE`，究竟在补什么？

[函数渲染器](../../metricflow/sql/render/expr_renderer.py#L170) 对每个参数递归调用 `render_sql_expr`，用逗号连接参数，再在外面写函数名和括号。到底把哪些参数传进来，取决于第 3 篇的结构转换和第 5 篇的优化结果。

- [第 132 行](../case-10.sql#L132) 把五路的 `user__region` 放进 `COALESCE`，某一路没有对应分组时可从其余输入取得地区。这里没有数字 0。
- [第 252 行](../case-10.sql#L252) 在日历分支内部用 `COALESCE(__calendar_order_lines, 0)`，来自 [指标的空值映射](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L805)。[第 321 行](../case-10.sql#L321) 的 WHERE 在它的内层，已经被排除的行不会因这次补值重新出现。
- [第 141 行](../case-10.sql#L141) 在五路合并后用 `COALESCE(MAX(subq_57.calendar_order_lines), 0)`。若其他分支有该分组而日历分支没有，顶层仍可为这一列补零。

因此，读 SQL 时应连同所在的 SELECT 和它的输入一起看。仅搜索到了 `COALESCE`，还无法判断它负责分组键合并还是指标补值。

## 5. 有地区和日期条件，为什么参数集为空？

[原请求](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L282) 在筛选模板中直接写了 `'east'`、`'west'`。转换器在 [构造过滤表达式](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1053) 时就拿到了 `filter_spec.where_sql` 和 `filter_spec.bind_parameters`。地区和 VIP 条件在 [第 53 行](../case-10.sql#L53) 已经是 SQL 文本。日期范围则通过 [BETWEEN 表达式](../../metricflow/sql/render/expr_renderer.py#L386) 和 [字符串字面量](../../metricflow/sql/render/expr_renderer.py#L197) 写成 [第 51 行](../case-10.sql#L51) 的两个日期。不要把这里的筛选模板与 SQL 渲染器混在一起。case 10 的整条 SELECT 由九段渲染方法拼成，[`Template` 的 CREATE TABLE 分支](../../metricflow/sql/render/sql_plan_renderer.py#L396) 没有执行。

在 [单测第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291) 直接比较，任务接收到的是渲染器返回的同一份 SQL 内容和参数。

```python
rendered = result.convert_to_execution_plan_result.render_sql_result
statement = result.sql_statement
print(rendered.sql == statement.sql, rendered.bind_parameter_set == statement.bind_parameter_set)
print(dict(statement.bind_parameter_set.param_dict))
print(len(statement.sql.splitlines()), len(statement.without_descriptions.sql.splitlines()))
```

输出依次为 `True True`、`{}`、`337 285`。[`without_descriptions`](../../metricflow/execution/execution_plan.py#L59) 去掉以 `--` 起头的说明行并保留绑定参数。原单测 [打印完整版本、返回精简版本](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L16)，因此用 SQLGlot 调试时行号会不同。

### 单独验证参数合并的边界

[`SqlBindParameterSet.merge`](../../metricflow_semantics/sql/sql_bind_parameters.py#L94) 返回合并结果，不原地修改调用者。同名同值保留一份，同名异值会抛错。多数调用点都接收了返回值，例如 [比率](../../metricflow/sql/render/expr_renderer.py#L378) 和 [列列表](../../metricflow/sql/render/sql_plan_renderer.py#L171)。但在当前版本的 [逻辑表达式第 212 行](../../metricflow/sql/render/expr_renderer.py#L212)，调用 `combined_parameters.merge(...)` 后没有把返回值存回变量。

下面是**独立的内存示例**，只调用渲染器，不运行 SQL。它特意放入一个非空的参数，便于观察 case 10 的空参数集不能覆盖的情况。在 MetricFlow 的 Hatch 环境中另开控制台运行。

```python
from metricflow.sql.render.postgres import PostgresSqlExpressionRenderer
from metricflow_semantics.sql.sql_exprs import SqlStringExpression, SqlLogicalExpression, SqlLogicalOperator
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet

left = SqlStringExpression.create("region = :region", SqlBindParameterSet.create_from_dict({"region": "east"}))
right = SqlStringExpression.create("vip_flag")
combined = SqlLogicalExpression.create(operator=SqlLogicalOperator.AND, args=(left, right))
renderer = PostgresSqlExpressionRenderer()
for expr in (left, combined):
    part = renderer.render_sql_expr(expr)
    print(part.sql, dict(part.bind_parameter_set.param_dict))
```

本次在 `2fe7b184e` 得到以下结果。

```text
region = :region {'region': 'east'}
(region = :region) AND (vip_flag) {}
```

第二行仍有占位符，但参数已经丢失。这个例子用于定位该版本的行为，不属于 case 10 的请求。排查类似问题时，可以先比较单个表达式和组合表达式的参数，再沿 SELECT、任务、客户端依次检查。[第 7 篇](../execution-plan/README.md) 接着看最后两层。
