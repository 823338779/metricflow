# case10：实际 SQL 节点引用关系

[打开 Dataflow / SqlPlanNode 对照页](sql-node-comparison.html) · [完整 SVG](sql-node-references.svg) · [节点与边 JSON](sql-node-references.json)

本图使用与 case10 相同的请求生成数据流计划，以其 CTE 候选集合转换 SQL，挂载顶层 CTE 定义后、运行 SQL 优化器之前提取节点引用。生成过程中不执行数据库查询，也不运行测试用例的断言。

共有 77 个 SqlPlanNode 对象、76 条对象引用、11 条 CTE 名称引用。每个实际对象单独绘制，包括复制产生的对象；列、WHERE、ON 等表达式内部的 SqlExpressionNode 没有展开。

## 如何对照

- 左侧是原来的 48 节点数据流 DAG，箭头为输入 → 使用者。
- 右侧是实际 SQL 计划，箭头为引用持有者 → 被引用对象，方向与左侧相反。
- 点击数据流节点可高亮其对应的全部 SQL 节点；点击 SQL 节点可查看字段与直接引用。
- 下拉框可以聚焦主查询或某个 CTE 的对象引用子树；聚焦不会把 CTE 名称引用当作对象指针继续展开。
- SQL 节点标签中的 Dataflow 表示转换来源。过滤处理会改写父 SELECT 的列别名，此类新节点仍标注原父数据流节点来源，不意味着它与原 SELECT 是同一个对象。

## 边的含义

| 边标签 | 实际字段 / 行为 |
|---|---|
| from_source | SELECT 引用 FROM 输入 |
| join[i] | join_descs[i].right_source；同时显示 JOIN 类型 |
| cte_sources[i] | 顶层 SELECT 持有 WITH 定义 |
| select_statement | SqlCteNode 持有定义中的 SQL |
| 紫色虚线 | SqlTableNode 通过名称引用 CTE；实际对象没有指向 SqlCteNode 的父指针 |

以 sma_10001 为例，对应关系包含定义中的 SELECT、SqlCteNode，以及不同消费位置读取该 CTE 的 SELECT。读取 SELECT 的 FROM 指向 SqlTableNode，后者的表名为 sma_10001_cte；图中额外用虚线说明该名称解析到哪个定义。

与旧的 [SqlDataSet 对照图](index.html) 不同，本图没有强制一个 Dataflow 节点对应一个右侧框。48 个数据流节点的转换来源均已关联到图中，内部表引用节点没有独立的数据流节点。

[case10.sql](case10.sql) 是 O5 优化后的最终文本，因此其 SELECT 层数和本图不相同。SQL 优化会裁剪列、合并查询层和简化别名。

生成后核对了节点数量、全部引用端点、48 个数据流节点的对应关系、SVG XML 以及 HTML 内 JavaScript 的语法。未运行构建或项目测试。
