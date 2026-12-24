# 从一列追到两个 CTE，怎样读懂优化器的决定？

[主文与全图统计](./README.md) · [交互回放](./index.html#0) · [本次生成的 SQL](../case-10.sql) · [单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)

假设你在排查 `orders_per_signup` 的分母。比率 CTE 内部能看到 `MAX(cm_8_cte.user_signups)`，外面只有 `NULLIF(user_signups, 0)`。这两个 `user_signups` 究竟取自哪里？跟着四个断点，从列需求、子查询替换、连接重写一直追到渲染标志。下文以原单测单独运行时的别名为准。

## 1. 沿引用逆向找列，沿定义确认输出

[第四篇](../cte-branches/README.md) 已经把公共分支变成 CTE。读 `cm_8_cte` 时，`SqlTableNode` 里只有表名。若只沿它的 `parent_nodes` 走，遇到这个表引用就到头了。要知道这列到底怎么来，必须在当前可见范围内找到同名的 `SqlCteNode`，然后进入该定义的 `select_statement`。

```mermaid
flowchart TD
    A["报表直接显示注册数"] --> T1["表引用 cm_8_cte"]
    B["比率分母需要注册数"] --> T2["另一处表引用 cm_8_cte"]
    T1 -.->|查别名| D["同一个 CTE 定义"]
    T2 -.->|查别名| D
    D --> S["SELECT · 按日期、地区、VIP 汇总"]
    S --> U["读 sma_10002_cte 的注册标记和分组"]
    V["订单侧按 user 补维度"] --> W["读 sma_10002_cte 的 user、region、vip_flag"]
    U -.->|4 项| M["用户 CTE 定义 · 7 项"]
    W -.->|3 项| M
```

上图按列需求传播方向画。虚线需要额外的别名映射。两种使用方式也解释了为什么用户 CTE 内同时看到 `region` 和 `region AS user__region`。订单关联要读前者，注册分支按后者分组。底层值相同，调用方约定的列名不同，两项都必须保留。

### 断点 A · 同一个定义怎样累积需求？

在 [`_map_required_column_aliases_in_potential_cte` 返回到定义前](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L143)，设置条件 `table_name == "sma_10002_cte" and bool(column_aliases)`。观察两个表达式。

```python
sorted(column_aliases)
sorted(self._current_required_column_alias_mapping.get_aliases(cte_node))
```

| 停下时 | 本次新增请求 | 合并后 |
| --- | --- | --- |
| 首批 | `region, user, vip_flag` | 3 项 |
| 第二批 | `__user_signups, metric_time__day, user__region, user__vip_flag` | 7 项 |
| 后续重复调用 | 上面两种情况之一 | 仍是 7 项 |

这里 [`add_aliases`](../../metricflow/sql/optimizer/column_pruning/node_to_column_alias_maping.py#L32) 对已有集合执行 `update`。随后 [`visit_cte_node`](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L119) 把累计需求转给内部 SELECT。你可能反复停在同一行，最终只有一个用户 CTE。把条件改成 `table_name == "sma_10001_cte" and bool(column_aliases)`，去掉重复后会看到累积大小为 3、5、6。可在 [订单 CTE 的回放](./index.html#1) 试着取消任一读者。

**列名从哪里来？** [`_search_for_expressions`](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L81) 合并当前层各子句的表达式来源信息。对于 `subq_24.user_signups` 可以按表别名定位右侧输入。对未限定来源的列名，[处理逻辑](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L247) 会把它标给各个来源。遇到 `used_columns is None` 的字符串表达式时，[第 193 行](../../metricflow/sql/optimizer/column_pruning/required_column_aliases.py#L193) 走保守分支，先保留直接输入中能够确定的全部列。本例的 `orders_per_signup * 100` 正属此类。

## 2. 展开一轮实际的列替换

[注册数回放](./index.html#2) 最后两层能合并。原因可以用一个键值对表示。`subq_23` 是外层给内层查询取的局部名字，`__user_signups` 是它暴露的列名。两者组合才能准确定位要替换的表达式。

```text
⑦ 输出项      subq_23.__user_signups AS user_signups
⑥ 的列定义    SUM(subq_20.user_signups) AS __user_signups
替换后的项    SUM(subq_20.user_signups) AS user_signups
```

这里的 ⑥ 已经与前面几层完成了局部折叠。若在整个优化器调用前查看最初的 ⑥，会看到 `SUM(subq_22.__user_signups)`。这两个输入名的差异来自 [先递归处理父层](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L97) 的顺序。

[构造替换表](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L390) 和 [重写选列](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L402) 的代码可简化为下面两步。`replacements` 的键保留输入来自哪一个来源，值保留内层完整表达式。结果继续使用外层的 `column_alias`。

```python
replacements = SqlColumnReplacements({
    SqlColumnReference(table_alias=parent_node_alias, column_name=c.column_alias): c.expr
    for c in parent_node.select_columns
})
new_columns = tuple(
    SqlSelectColumn(expr=c.expr.rewrite(replacements), column_alias=c.column_alias)
    for c in old_select_columns
)
```

重写同时要处理 [排序和限行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L696)、[分组与筛选](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L717)。例如有两层限行时取较小值。两个层次都已分组时，[第 252 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L252) 直接拒绝折叠，避免只保留一次分组就改变含义。

### 断点 B · 哪些层最终保留？

在 [第 241 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L241) 加条件 `node.from_source_alias == "subq_26"`，查看下列两项，预期分别为 `"orders_per_signup * 100"` 和 `None`。

```python
node.select_columns[-1].expr.sql_expr
node.select_columns[-1].expr.used_columns
```

[第 127–135 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L127) 检查 SELECT、WHERE、GROUP BY 和 ORDER BY 的表达式。这里出现字符串表达式，所以没有直接把文本中的列名替换成更内层的公式。**第 1 节的列裁剪关心字符串依赖哪些列，此处的子查询重写关心能否安全地改写它。** 即使能查到依赖，也不能据此推断允许展开。

再到 [第 320 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L320) 看 `node.from_source_alias == "subq_25"` 的比率层。三项结果为 3、`SqlRatioComputationExpression` 和 `False`。

```python
len(from_source_node_as_select_node.group_bys)
type(node.select_columns[-1].expr).__name__
self._select_columns_are_column_references(node.select_columns)
```

分母和分子已经由内层分别对齐到日期、地区、VIP 粒度。外层还要算除法，这超出了“只读已经分组的列”的规则。因而 `subq_25` 保留，下一篇 Renderer 仍有一层单独的比率 SELECT 可渲染。

> 同一条断点有时会命中两次。[先处理父层](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L107) 已访问 CTE，最外层折叠时 [重新附上 CTE](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L737) 又会调用 `accept(self)`。本次 `subq_25` 在第 320 行停两次。最终图中的定义数量以根的 `cte_sources` 为准。

## 3. JOIN 的右侧为什么能少一层？

[有 JOIN 的 SELECT 走单独的分支](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L638)。先检查来源别名冲突和表达式歧义，再判断某个来源是否足够简单。这里的 `subq_24` 只从 `cm_8_cte` 取列，自己没有 WHERE、GROUP BY、ORDER BY、LIMIT 或 JOIN，选列也满足 [`_is_simple_source`](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L197)。右侧还要通过 [表达式长度特征和确定性检查](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L533)。

### 断点 C · 追踪分母如何换名字

在 [第 612 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L612) 加条件 `node.from_source_alias == "subq_17"`。比较同一处 JOIN 右表的别名。

```python
node.join_descs[0].right_source_alias
new_join_descs[0].right_source_alias
```

本次从 `subq_24` 变为 `cm_8_cte`。以下节选保留同一组对应项，省略日期和 VIP 等其他条件。

| 使用点 | 重写前 | 重写后 |
| --- | --- | --- |
| 分母 | `MAX(subq_24.user_signups)` | `MAX(cm_8_cte.user_signups)` |
| 关联键 | `subq_17.user__region = subq_24.user__region` | `subq_17.user__region = cm_8_cte.user__region` |
| 地区列及分组 | `COALESCE(subq_17.user__region, subq_24.user__region)` | `COALESCE(subq_17.user__region, cm_8_cte.user__region)` |

只改右表会留下悬空的 `subq_24`。所以代码既 [重写各子句](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L45)，也会 [再检查所有 JOIN 的 ON 条件](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L567)。被展开的是读 CTE 的一层投影，注册数的定义仍在，另一个直接请求注册数的分支仍然能引用它。

**为什么最外层没有照做？** 在 [第 525 行](../../metricflow/sql/optimizer/rewriting_sub_query_reducer.py#L525) 检查 `clauses_to_rewrite.contains_ambiguous_exprs`。本例顶层 `calendar_order_lines` 对应的补零表达式含字符串节点 `"0"`，触发了 [歧义检查](../../metricflow_semantics/sql/sql_exprs.py#L151)。这次保留了五路来源。之后仍可以把外面的排序和写出层折入这个 SELECT，两处判断针对不同的节点。

## 4. 检查最后的输出是否仍与第一篇相符

### 断点 D · 追踪别名简化并交给 Renderer

回到 [优化器循环第 258 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258)，第三、四次停下来时执行以下代码。

```python
ratio = next(c.select_statement for c in sql_node.cte_sources if c.cte_alias == "cm_9_cte")
denominator = ratio.select_columns[-1].expr.denominator
print(denominator.col_ref.table_alias, denominator.col_ref.column_name, denominator.should_render_table_alias)
print(len(sql_node.join_descs), len(sql_node.group_bys), sql_node.limit)
print([(item.expr.column_alias, item.desc) for item in sql_node.order_bys])
```

两次输出的第一行分别为 `subq_25 user_signups True` 和 `subq_25 user_signups False`。剩余结果均为 `4 3 20` 和 `[('metric_time__day', False), ('gross_revenue', True), ('user__region', False)]`。

[比率表达式的 `rewrite`](../../metricflow_semantics/sql/sql_exprs.py#L1771) 将渲染标志传给分子和分母。[渲染列引用](../../metricflow/sql/render/expr_renderer.py#L130) 时才根据它决定是否写 `subq_25.`。[渲染比率](../../metricflow/sql/render/expr_renderer.py#L365) 时还要处理类型转换与分母为零的情况。结果是 [单测第 307 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L307) 断言的 `NULLIF(user_signups, 0)`。

最后到 [单测第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291)，检查 `result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan.render_node`。它就是 [下一篇](../sql-renderer/README.md) 的入口。若列顺序异常，可对比优化器四次快照里的 `[c.column_alias for c in sql_node.select_columns]`。若四次都相同，继续向上检查 [写出层如何应用列排序器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L868)，再比对 Renderer 最终输出。
