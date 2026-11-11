# MetricFlow explain 学习进度

- 已从第九个单测 `test_09_explain_fact_dimension_and_linked_filter` 的请求解析，读到 `DepthFirstSearchMetricEvaluationPlanner.build_plan` 返回指标依赖图。该用例查询 `gross_revenue`，按订单状态、用户 VIP 标记和门店类型分组，并筛选已支付且用户为 VIP 的明细。
- 已补充查询筛选作用域、指标规格、分组与下推状态，以及 DFS 的叶子分支、逐层展开、时间偏移与筛选、节点复用、父项回栈、直接依赖边方向和顶层透传的中文注释。
- 依赖示例使用 `signup_index -> orders_per_signup -> order_lines / user_signups`：前者是 `orders_per_signup * 100`，比率的分子是订单明细行数，分母是注册数。此示例用于理解展开过程，不是第九个单测实际请求的指标。

## 当前进度（2026-11-06）

已从 case09 切换到新增的 `test_10_explain_comprehensive_metric_query`，学习到数据流图构建与优化完成、准备调用 `convert_to_execution_plan()` 的边界。已解释 Combine 节点的 SQL 转换意图，但尚未逐步跟完完整 SQL 转换和渲染链路。

### case10 与实际拓扑

- 查询全部七个指标，按地区、日期、VIP 分组，筛选 east/west 地区 VIP 用户及 2024-01-01 至 2024-01-07 的数据；包含升降序排序、`LIMIT 20`、`INPUT_ORDER` 和 SQL 优化等级 O5。
- `signup_index -> orders_per_signup -> order_lines / user_signups` 现在是 case10 的真实依赖链。另有 `gross_revenue`、`units_sold`、`calendar_order_lines`；后者连接时间脊并补零。
- 实际读取过求值图：8 个节点、10 条依赖边。顶层直接依赖七个指标节点，派生链复用比率、订单明细数和注册数节点。
- 默认 DFS 规划器逐个创建简单指标节点，即使来自同一模型也不在此合并；PassThrough 规划器的 BaseMetricQueryNodeBuilder 才按模型、过滤、偏移和查询属性等分组。
- case10 不触发 `output_group_by_metric_instances`，普通维度分组不需要这个特殊输出模式。

### 已讲解的构建环节

- `MutableMetricEvaluationPath` 从顶层节点开始，原地追加依赖边、回退；`find_paths_dfs(target_nodes=None)` 先产出依赖路径，再产出当前路径。
- case10 的路径产出顺序为：order_lines、user_signups、orders_per_signup、signup_index、order_lines、user_signups、orders_per_signup、gross_revenue、units_sold、order_lines、user_signups、calendar_order_lines、顶层。13 次产出中实际转换 8 个节点，其余 5 次由外层字典跳过。
- 求值图的拓扑关系由 plan 的边保存，使用 `source_nodes()` 看依赖、`target_nodes()` 看使用者；MetricQueryElement 本身不保存父子节点关系。
- `accept(converter)` 按节点类型分派 Visitor。`visit_simple_metrics_query_node()` 遍历该节点的输出指标，以完整构建上下文查缓存，未命中则构建分支；单分支直接返回，多分支创建 Combine。
- 区分两层缓存：`query_node_to_dataflow_node` 按求值节点去重；`simple_metric_node_cache` 按单指标构建输入复用分支。缓存的是计划节点，不是数据库查询结果。
- `_build_simple_metric_recipe()` 整理分组、指标定义级/额外过滤、时间偏移和时间脊规则。普通 order_lines 使用聚合前过滤，无累计、偏移或时间脊；日期范围由下推状态单独传递。
- `_build_aggregated_simple_metric_input()` 已按断点讲到输入规格、必需维度、累计/偏移分支及 `_find_source_node_recipe()` 入口。选源搜索内部尚未逐步走完；后续维度 JOIN、两轮选列、过滤、聚合和 ComputeMetrics 的职责已概述。
- 数据流分支返回末端节点，通过 `parent_nodes` 连接完整上游。分组语义由保留的维度实例与聚合节点共同表达，不是每个节点都保存显式 `group_by` 字段。

### Combine 与 SQL 边界

- case10 优化后的顶层 Combine 有五条输入分支：signup_index；orders_per_signup；gross_revenue + units_sold + order_lines；user_signups；calendar_order_lines。五个分支提供七个指标，不等于五个 CTE。
- 节点类型声明组合操作，`parent_nodes` 指定输入；`description` / `graphviz_label` 仅用于展示。Combine 的 `aggregated_to_elements` 使用基类默认空集合，不能据此判断没有分组。
- SQL Visitor 读取各父分支的 InstanceSet，校验分组项一致；有分组项时按这些键做 FULL OUTER JOIN，无分组项时做 CROSS JOIN。通过 COALESCE 统一分组键，再聚合处理 NULL 键造成的重复分组。
- `build_plan()` 追加最终排序、限行、别名和输出节点，再进行数据流优化；随后 `convert_to_execution_plan()` 负责正式的 SQL 计划转换、优化、渲染和执行任务封装。构建阶段也可能通过数据集解析器推导 SQL 输出结构，不能理解为此前完全不涉及 SQL。
- `explain()` 只生成计划与 SQL，不执行查询或写表。

## 下一步断点

1. 若继续细读数据流构建：从 order_lines 的 `_find_source_node_recipe()` 进入，观察订单来源选择、用户维度关联方案，再回到 `_build_pre_aggregation_plan()` 和 `AggregateSimpleMetricInputsNode`。
2. 若沿当前主线进入 SQL：在 `MetricFlowEngine._create_execution_plan()` 的 `convert_to_execution_plan()` 调用处进入，跟踪输出节点如何递归消费父节点。
3. 重点观察 `visit_combine_aggregated_outputs_node()` 中的 `parent_data_sets`、各父分支 `instance_set.spec_set`、`linkable_specs`、`join_type` 和连接描述，再跟进 SQL 优化及 PostgreSQL renderer。

## 已完成修改与验证

- 新增 case10 和 README 学习路线；补充数据流构建主链的关键中文注释，保留已有业务行为及维值映射实现。
- 最近的代码注释补充已通过可执行 token 对比，确认只改变注释；整组 10 个用例通过，diff 检查通过。
- 环境缺少 `make`，`make lint` 和 `make test` 未能执行，不能视为全仓检查通过。本次进度文档更新仅做内容和 diff 检查。

## 云端同步进度（2026-11-11）

本节接续上面的历史记录。基线为 `origin/develop` 的 `5a10d1e83`；学习来源为 [Explain metric query conversion flow 分享对话](https://chatgpt.com/s/cx_6af43bc147408191a6f6da867f93b2a3)。本次重新核对源码并补充中文注释、讲解文档，不改变业务行为、维值映射、测试或 CTE 算法。

### 从 SQL 转换入口继续，一次看一个步骤

1. `convert_to_sql_plan()` 按请求优化等级选择选项。case10 请求 O5 和 INPUT_ORDER；出现转换错误时可能降级尝试，不能把请求等级当作最终实际等级。
2. `convert_using_specifics()` 的 `pending_nodes` / `visited` 从 sink 沿 parent_nodes 检查可达上游，校验维值映射节点是否处于允许的输出边界。这一步不是 SQL 生成，也不扫描其他无关节点。
3. SQL Visitor 按数据流节点类型递归转换并缓存输出。`SqlDataSet` 包含 `InstanceSet` 与 SQL 结构，不保存父 SqlDataSet 指针；缓存不是实际查询结果缓存。
4. `InstanceSet` 是输出语义字段元数据，不是数据行。实例保留 spec、defined_from、associated_columns；接口允许一个实例关联多个 SQL 列，不能把字段实例数量总等同列数。
5. `SqlDataSet` 构造时 `sql_select_node`、`sql_node` 恰好传一个。`.sql_node` 返回已持有的节点，不是在访问 property 时才生成 SQL。
6. 数据流节点与最终子查询并非一一对应：源节点、CTE 读写、SQL 优化都会改变结构。两个 SqlDataSet 可以复用同一个未变化的 InstanceSet。

### CTE：先分析共享，再生成定义和读取

- 每轮完整路径计数，再沿每条路径截取首先遇到的公共节点，下一轮从选中节点共同重新计数。终止条件是空结果，不是“没有新增候选”。
- 十轮是分析保护上限，不是 SQL 嵌套层数。未截断、无重复 parent 边的可达 DAG 上，最终候选集合与直接使用者数大于 1 的集合相同。详见 [多轮与出度法讨论](算法讲解/cte-多轮查找与出度法讨论.md)。
- `CteGenerationResult.select_columns` 是读取当前 InstanceSet 全部输出列的表达式，不是 CTE 定义，也尚未按最终使用情况裁剪。后续优化器再处理列裁剪。
- `cte_node` 持有截至当前节点的 SQL 子图，WHERE 等条件在 SQL 结构里，不在 InstanceSet 里。不能预先吸收下游过滤；历史 sma_10001 是订单源时间转换，不含后面的日期、地区、VIP 过滤。
- `_node_to_cte_generation_result` 缓存定义、读取表达式和语义输出。CTE 引用不保证数据库物化或只执行一次。

### 从订单来源 rss 到 sma：源时间与 metric_time 分开理解

- case10 的 `ordered_on` 来自物理 `ordered_at`。该 fixture 下 5 种时间粒度（day/week/month/quarter/year）与 6 种 date part（year/quarter/month/day/dow/doy），每种再有本地路径和 order_line 路径，共 22 个源时间实例；这不是通用常数，也不是 22 个物理时间字段。
- 实体入口收集显式 primary_entity_reference 及 PRIMARY/UNIQUE/NATURAL；FOREIGN 不作为本模型属性入口。order_line 表示引用维度的路径，不决定指标时间。指标时间来自 agg_time_dimension=ordered_on。
- `visit_metric_time_dimension_transform_node()` 先筛选聚合时间相同的简单指标输入。案例保留 order_lines=1、gross_revenue=line_amount、units_sold=quantity、calendar_order_lines=1。此循环还未执行聚合，也未创建 metric_time。
- `matching_time_dimension_instances` 只选择本地且匹配 ordered_on 的 11 个实例，用于生成 metric_time；输出先保留全部 22 个时间实例，不会因为筛选而删除带 order_line 路径的一组。
- 后续为新时间实例建立 `metric_time__day → ordered_on__day` 等有序列映射，再追加 metric_time 输出并构造 SELECT。旧暂停点是该循环前，但分享对话后续还继续讨论了下列内容。

### 后续已讲解：列关联、类型分类与 SQL 引用

- `InstanceSetTransform` 是泛型抽象转换接口。不同实现可以筛选实例、改变列关联，或生成 SELECT 表达式；不处理数据库数据行。
- `ChangeAssociatedColumns` 使用 spec 和 resolver 对齐输出列关联，确保元数据与 SELECT 列名一致，不改变粒度、过滤等语义。日期过滤后的这一调用可能只是再次确认相同命名约定。
- `_GroupInstanceByTypeVisitor` 仅按实例类型分组收集成各类 tuple，不是 SQL GROUP BY，不执行聚合、不做语义去重。Visitor 是项目的分派约定，不是分类的唯一写法。
- `SqlSelectStatementNode`、`SqlTableNode`、`SqlCteNode` 都是 SqlPlanNode；另有写表场景的 `SqlCreateTableAsNode`。类型继承不能当作计划依赖边。
- SQL 对象通过 FROM、JOIN、CTE 定义形成引用，方向是下游查询 → 上游输入；数据流图通常用输入 → 使用者。按 CTE 名称读取属于逻辑关联，不能画成同一种 Python 对象引用。
- 优化前 SqlDataSet 对照图按数据流转换结果组织，并非“每个数据流节点对应唯一最终 SQL 节点”。最终渲染器再把结构变成 PostgreSQL SQL；explain 不执行查询。

### 图与运行数据的来源边界

分享对话描述了 48 个数据流节点、54 条边、4 个 CTE、15 层布局，以及 77 个优化前 SQL 节点。但公开分享页没有可下载的原 SVG、HTML、SQL、JSON，也没有完整补丁。本次不把这些历史统计声称为重新测量结果，不凭数字捏造完整运行拓扑或最终 SQL。

已保存可静态核对的 [多轮 CTE 教学图](算法讲解/case10拓扑图/cte-多轮示例.svg) 和算法讨论。要恢复完整真实运行图，仍需原始快照或一次另行允许的 explain 计划采集；本次没有为此运行测试或项目。

### 下一步断点

沿现有进度继续，以 sma 后的日期过滤为起点，逐个对照父 SqlDataSet、SELECT 列与 ChangeAssociatedColumns 的输出；再进入 Combine 的 FROM/JOIN、CTE 定义及引用，最后跟 SQL 优化器与 renderer。保持“一次一个步骤”的讲解方式，不退回旧的 metric_time 循环前暂停点。

### 本次验证范围

只做静态源码、diff 和文档链接核对；不编译、不构建、不运行测试。上文“整组 10 个用例通过”属于历史记录，不代表本次执行或当前分支的测试结果。
