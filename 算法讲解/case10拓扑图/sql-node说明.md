# Case10：从数据流读到 SQL 对象

## 本次恢复的边界

来源是[学习对话](https://chatgpt.com/s/cx_6af43bc147408191a6f6da867f93b2a3)，云端基线为 `origin/develop` 的 `5a10d1e83e7171821c63869b79005e4d7077a6ae`。

分享页没有原始 SVG、HTML、JSON、SQL 下载链接或补丁正文；仓库也没有本例的完整输出快照。本次只静态读源码，不运行 explain、测试、构建，因此不能恢复原先声称的完整 48 节点 / 54 边 / 15 层 DAG 或 77 节点 SQL 引用图，也不能确认当前运行仍有这些数量。四个 CTE 和节点 ID 也只是历史记录，不是本次测量。

已提供：

- [左右对照页面](index.html)：同位置比较数据流与转换结果的概念。
- [顶层数据流 SVG](dataflow-top-level.svg)：仅复原分享对话明确列出的八个顶层节点和连接，省略其余上游。
- [SqlDataSet 投影 SVG](dataset-projection.svg)：沿用左图布局，不是 SQL 对象引用图。
- [局部历史节点 JSON](historical-top-level.json)：标明历史来源和省略范围。
- [SQL 对象引用概念 SVG](sql-reference-concept.svg)：说明对象边和 CTE 名称边，不伪造 case10 对象 ID。

未生成所谓“最终 SQL”，也没有伪造节点对应高亮。恢复完整真实图需要原始导出，或另行允许执行针对本例的 explain 并导出转换结果；即使 explain 不执行最终业务 SQL，本次也没有运行它。

## 第一步：先看 SqlDataSet 装了什么

[`SqlDataSet`](../../metricflow/dataset/sql_dataset.py) = `InstanceSet`（输出语义实例和列关联）+ `SqlPlanNode`（SQL 结构），还可能携带待处理的输出维值映射。它不保存父 SqlDataSet 指针，InstanceSet 也不是数据行。

构造参数 `sql_select_node` 与 `sql_node` 必须恰有一个有效值。`.sql_node` 返回其中已有对象，不是访问属性时才生成 SQL。`.checked_sql_select_node` 则要求确实保存了标准 SELECT。

## 第二步：看 SQL 节点类型，不把“父类”当“上游”

[`SqlPlanNode`](../../metricflow/sql/sql_plan.py) 是类型基类；继承只说明对象种类，不描述查询输入。常见种类包括：

- `SqlSelectStatementNode`：SELECT，带 FROM、JOIN、WHERE、GROUP BY 等结构。
- `SqlTableNode`：物理表或 CTE 名称读取；它本身不是完整 SELECT。
- `SqlCteNode`：CTE 定义，`select_statement` 引用定义内部 SQL。
- 其他场景还有 `SqlCreateTableAsNode`、`SqlSelectTextNode`，不能把前面三种当成完整枚举。

## 第三步：区分两种箭头

[`SqlSelectStatementNode.create`](../../metricflow/sql/sql_select_node.py) 把 `from_source`、各 JOIN 的 `right_source`、`cte_sources` 收入 `parent_nodes`。因此画对象引用时，实线指向“下游 SELECT → 上游输入”，与数据流图的“输入 → 使用者”相反。

[`SqlCteNode`](../../metricflow/sql/sql_cte_node.py) 直接引用其 `select_statement`。读取 CTE 的 `SqlTableNode` 只保存表名，通过 CTE 名称映射解析到定义，不能伪装成同一种直接对象边；概念图用紫色虚线表示名称关系。FROM / JOIN 是字段引用关系，不是继承关系。

## 第四步：回到转换器核对

[`DataflowNodeToSqlCteVisitor`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py) 先得到普通转换结果，再为选中的节点保存 CTE 定义、读取列及 InstanceSet。后续访问可返回按 CTE 名称读取的 SqlDataSet。`select_columns` 是当前实例集对应的读取列，不等同于 CTE 定义，且还没有做最终列裁剪。

一个数据流节点的转换可能涉及多个 SQL 对象；多个结果也可能共享结构或 InstanceSet。后续 SQL 优化器还会合并、裁剪和改写，因此按数据流节点排列的 SqlDataSet 投影，绝不是实际 SQL 对象的一对一拓扑。

## 第五步：核对本例，而不是把历史 ID 当契约

当前[测试入口](../../custom_tests/rendered_query_1/test_rendered_query_1.py)请求七个指标，按地区、日、VIP 分组，筛选 2024-01-01 至 2024-01-07 的 east/west VIP，排序后限 20 行，并请求 O5 和 INPUT_ORDER。YAML 明确规定 `signup_index = orders_per_signup * 100`，后者依赖 `order_lines / user_signups`。

上述业务依赖可静态核对；`cm_9` 等运行 ID、实际 CTE 数、优化后的查询层数则不能由 YAML 唯一推出。学习时先理解业务依赖，再读 Visitor 转换，最后检查实际运行图，不反过来把图中编号当永久身份。
