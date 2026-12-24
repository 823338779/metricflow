# 第 3 篇详解 · 一列 `order_lines` 穿过了哪些对象？

[回到主线](./README.md) · [从分子开始回放](./index.html#3) · [完整 SQL](../case-10.sql) · [第 4 篇](../cte-branches/README.md)

看 [SQL 的第 84 行](../case-10.sql#L84)，明细数使用 `SUM(order_lines)`。再往外看[第 73 行](../case-10.sql#L73)，却是 `MAX(subq_17.order_lines)`。同一列的聚合方式为什么变了？要回答这个问题，得分清当前层读到的究竟是明细行，还是已经按天、地区和 VIP 汇总好的数据。

## 1. 先学会拆开一个 `SqlDataSet`

[`SqlDataSet`](../../metricflow/dataset/sql_dataset.py#L25) 把两部分一起返回。`sql_node` 让外层继续搭建 SQL，`instance_set` 让外层判断哪些列可用、每列表示什么。此处还没有数据库返回的记录。

```mermaid
flowchart LR
    D["am_0 返回 SqlDataSet"] --> S["sql_node · ss_173"]
    D --> I["instance_set"]
    S --> F["from_source · ss_172"]
    S --> C["SqlSelectColumn<br/>SUM 的表达式 + 别名 __order_lines"]
    S --> K["group_bys<br/>日期、地区、VIP"]
    I --> V["SimpleMetricInputInstance<br/>order_lines · COMPLETE"]
    V --> A["associated_column<br/>__order_lines"]
    I --> G["1 个时间维度实例<br/>2 个普通维度实例"]
```

这两部分都有列名，但各自回答的问题不同。

| 对象 | 读哪项 | 使用场景 |
| --- | --- | --- |
| [`InstanceSet`](../../metricflow_semantics/instances.py#L332) | `simple_metric_input_instances`、`metric_instances` 等 | 判断这是简单指标输入，还是已经可供公式使用的指标 |
| [`SimpleMetricInputInstance`](../../metricflow_semantics/instances.py#L112) | `spec.element_name`、`aggregation_state`、`associated_column.column_name` | 找到这一个语义输入在当前 SELECT 暴露的列名与聚合状态 |
| [`SqlSelectColumn`](../../metricflow/sql/sql_plan.py#L117) | `expr`、`column_alias` | 描述该列如何计算、对外叫什么 |
| [`SqlSelectStatementNode`](../../metricflow/sql/sql_select_node.py#L96) | `from_source`、`join_descs`、`group_bys` 等 | 让上一层的 SELECT 成为本层 SQL 的输入 |

在 `am_0` 返回时，SQL 列别名与实例记录的列名都是 `__order_lines`。到了外层 `cm_7`，这个名字在输入侧仍然有效，但对外输出已经改成 `order_lines`。

## 2. 三次回传，名字、状态、类型分别改变

[明细数定义](../../custom_tests/rendered_query_1/yaml/metrics/order_lines.yaml) 把每条明细的输入设成常量 `1`，聚合方式为 `sum`。单测要求的日期、地区和 VIP 是本次统计分组。下表来自比率里计算分子的路径，SQL 片段用生成阶段的别名表示，便于和对象字段对应。

| 数据流节点 | SQL 节点 | 输入或指标实例 | 本层投影的含义 |
| --- | --- | --- | --- |
| `pfe_2` | `ss_172` | `SimpleMetricInputInstance`，`NON_AGGREGATED` | 过滤后留下三列分组及 `__order_lines` |
| `am_0` | `ss_173` | `SimpleMetricInputInstance`，`COMPLETE` | `SUM(subq_15.__order_lines) AS __order_lines` |
| `cm_7` | `ss_174` | `MetricInstance` | `subq_16.__order_lines AS order_lines` |

[聚合 Visitor](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L550) 的两个操作要分开看。第一个转换把聚合状态改成 `COMPLETE`，用于描述结果。第二个转换 [`CreateAggregatedSimpleMetricInputsTransform`](../../metricflow/plan_conversion/instance_set_transforms/aggregated_simple_metric_input.py#L69) 读取清单中定义的聚合函数，为当前列创建 SQL 聚合表达式。[构造 SELECT](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L583) 时，还会把其他三列放入 `group_bys`。

[计算指标 Visitor](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L601) 从输入的实例集合派生出一份输出集合，移除简单指标输入以及不需要透传的指标。输入集合仍可读取。`cm_7` 根据 `order_lines` 找到原输入，用其 [`associated_column.column_name`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L677) 构建列引用。最后把 [`MetricInstance` 和 `SqlSelectColumn`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L765) 分别加入语义结果与 SQL 投影。

**为什么在最终 SQL 里看到的是 `SUM(order_lines)`？** [过滤 Visitor](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L937) 需要让过滤条件能使用不带双下划线前缀的输入名。它[临时重命名](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L979)，加上 WHERE，再[恢复对外别名](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1018)。本例过滤条件只用地区、VIP，也经过该逻辑。后续 SQL 优化会合并一些中间投影。对照 [源列](../case-10.sql#L12)、[去掉前缀的投影](../case-10.sql#L92) 和 [SUM](../case-10.sql#L84)，可以看到最终保留下来的表达式。需要确认聚合前后的状态时，用实例字段最直接。

### 在同一行观察两个时刻

在 [第 583 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L583) 加条件 `node.node_id.id_str == "am_0"`。下面两项分别得到 `('__order_lines', 'NON_AGGREGATED')` 与 `('__order_lines', 'COMPLETE')`。

```python
for items in (from_data_set.instance_set, aggregated_instance_set):
    item = items.simple_metric_input_instances[0]
    print((item.associated_column.column_name, item.aggregation_state.name))
```

在 [第 787 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L787) 加条件 `node.node_id.id_str == "cm_7"`。以下值依次为 `'__order_lines'`、`0`、`'order_lines'`。这一次类型已从简单指标输入切换为 [`MetricInstance`](../../metricflow_semantics/instances.py#L256)。

```python
from_data_set.instance_set.simple_metric_input_instances[0].associated_column.column_name
len(output_instance_set.simple_metric_input_instances)
output_instance_set.metric_instances[0].associated_column.column_name
```

## 3. 组合结果时，为什么会有 MAX 和 COALESCE？

[`cao_2`](./index.html#5) 要把分子、分母装到同一行。先分别聚合，可以避免把订单明细和注册用户直接按日期、地区、VIP 联接造成行数相乘。两个分支可能覆盖不同日期，或者只在一个地区有记录。为保留单边出现的键，[组合 Visitor](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1139) 比较两边可关联的分组规格集合，相同且非空时选 `FULL OUTER JOIN`。若规格不一致会报错，没有分组项时则选 `CROSS JOIN`。

以一个**用于推演的例子**为准。假设同一天、同为 VIP，分子有 east 地区 6 条明细，分母有 east 的 3 次注册和 west 的 2 次注册。组合后，east 拿到 6 和 3，west 拿到空值和 2。若输出地区只选分子侧，west 的地区名就会丢失。`COALESCE(左侧地区, 右侧地区)` 可以保留它。

顶层 `cao_3` 的五路组合还需要将这个原则带进后续的 ON 条件。加入第三路时，键可能来自前两路中的任一路。[JOIN 构造器](../../metricflow/plan_conversion/to_sql_plan/sql_join_builder.py#L398) 把已经出现过的别名用于合并左侧的键。只展示地区的一项条件如下，日期和 VIP 同样参与匹配。

```sql
COALESCE(subq_27.user__region, subq_28.user__region) = subq_38.user__region
```

再考虑分组键本身允许 NULL 的情况。SQL 的等号不能让两个 NULL 成功匹配。外连接可能保留两行，输出键却归到同一组。因此 [组合节点重新按合并后的键分组](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1193)，[对已经聚合的指标列取 MAX](../../metricflow/plan_conversion/instance_set_transforms/instance_converters.py#L563)，从分开的行里取回该指标已有的值。这个步骤依赖每个输入分支已在目标粒度产出单个指标值。`MAX` 并不能替代前面的明细计数，也不能修复错误的多对多关联。

## 4. 从同一对输入走向两个公式

```mermaid
flowchart TD
    J["ss_186 · 三列分组 + 两个指标"] --> N["subq_25.order_lines"]
    J --> D["subq_25.user_signups"]
    N --> R["SqlRatioComputationExpression"]
    D --> R
    R --> C["ss_187 · orders_per_signup<br/>保存为 cm_9_cte"]
    C -.-> A["ss_188 · 第一次读取"]
    C -.-> B["ss_190 · 第二次读取"]
    A --> E["SqlStringExpression<br/>orders_per_signup * 100"]
    E --> I["ss_189 · signup_index"]
    I --> T["顶层 SELECT"]
    B --> T
```

[比率定义](../../custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml) 显式给出分子和分母，[转换器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L644) 通过列解析器取得两个列名，创建带两个子表达式的 [`SqlRatioComputationExpression`](../../metricflow_semantics/sql/sql_exprs.py#L1729)。直到 [表达式 Renderer](../../metricflow/sql/render/expr_renderer.py#L365) 才决定浮点类型和除零处理。可对照 [SQL 第 66 行](../case-10.sql#L66) 的 `CAST` 与 `NULLIF`。

[指数定义](../../custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml) 直接给出字符串，转换器把它放入 [`SqlStringExpression`](../../metricflow_semantics/sql/sql_exprs.py#L288)。两者都是一个 SELECT 列的 `expr`，内部结构却不同。对比率可以追到两个子表达式，对指数应检查 `sql_expr`。这也解释了为什么不能把所有 SQL 表达式都假定为一棵已经拆解好的运算符树。

**验证分子和分母。** 在 [第 747 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L747) 加条件 `node.node_id.id_str == "cm_9"`。两项结果是 `('subq_25', 'order_lines')` 和 `('subq_25', 'user_signups')`。它们共享同一个别名，因为上一层 `cao_2` 已经把两个指标放在同一张子查询里。

```python
for operand in (metric_expr.numerator, metric_expr.denominator):
    print((operand.col_ref.table_alias, operand.col_ref.column_name))
```

然后将条件换成 `node.node_id.id_str == "cm_10"`，查看 `metric_expr.sql_expr` 可得 `'orders_per_signup * 100'`。此时 `output_instance_set.metric_instances` 为空，第 781 行才把新建的指数实例并入输出。

最后回到 [顶层 SQL 的 SELECT 列表](../case-10.sql#L135)，指数取自 `subq_27`，比率取自 `subq_28`。两边分别从 [第 156 行](../case-10.sql#L156) 和 [第 166 行](../case-10.sql#L166) 读取同一个 `cm_9_cte`。下一篇从这两处读取反推 [公共分支怎样被选中和保存](../cte-branches/README.md)。
