# 4 个 CTE 定义，如何供 11 处读取？

[第 4 篇 · 公共分支筛选](./README.md) · [从生成定义开始回放](./index.html#7) · [查看渲染后的 SQL](../case-10.sql) · [第 5 篇 · 优化器](../sql-optimization/README.md)

[主文](./README.md) 已选出四个节点。现在跟着 `cm_9` 走两遍。第一次从指数进入，要展开分子、分母、构造 SQL 并写入定义。第二次从报表直接进入，只需再次读取已经命名的比率。这两次在调试器里走的代码不同。

## 1. 定义出现在哪一次返回？

[第 220 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L220) 从 `wrd_1.accept(to_sql_cte_visitor)` 开始。顶层组合节点 `cao_3` 先处理 `cm_10`，所以先碰到指数所需的比率。沿这条路径可以把“进入”和“完成”分开观察。这里略去部分单输入节点。

```text
进入   wrd_1 → obl_1 → cao_3 → cm_10 → cm_9
                                        └─ cao_2
                                           ├─ cm_7 · 计算分子
                                           │  ├─ sma_10001  ① 订单定义完成
                                           │  └─ sma_10002  ② 用户定义完成
                                           └─ cm_8 · 计算分母
                                              └─ sma_10002  复用②
回溯   cm_8 定义完成③ → cao_2 对齐分子和分母 → cm_9 定义完成④
       cm_10 读取④并乘以 100
继续   cao_3 进入第二路 cm_9 → 直接读取④
```

[`visit_compute_metrics_node`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L210) 把父类的指标转换方法交给 [`_default_handler`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L122)。当它在 [第 146 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L146) 调用父类方法时，父类还会通过 `self.get_output_data_set(parent)` 向上游递归。这里的 `self` 仍是 CTE Visitor，因此在 `cm_9` 的 SQL 算完之前，上游的三个定义已经收集完了。

### 两份 SQL 结构是怎样分开的？

下面是首次访问的简化逻辑。`selected` 表示第 4 篇主文得到的候选集。`to_subquery` 对应由各个 `visit_*` 方法传入的父类转换函数。

```python
def build_first_result(node, to_subquery, selected, generated):
    data_set = to_subquery(node)
    if node not in selected or data_set.pending_output_value_mapping is not None:
        return data_set

    alias = f"{node.node_id.id_str}_cte"
    definition = SqlCteNode.create(select_statement=data_set.sql_node, cte_alias=alias)
    result = build_generation_result(node, definition, data_set)
    generated[node] = result
    return result.get_sql_data_set()
```

1. **构造定义。** [第 147–168 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L147) 要求节点入选且没有待处理的输出值映射。本例四项都满足。别名来自节点 ID 加 `_cte`，重复别名会报错。`SqlCteNode.select_statement` 持有该处完整的计算。
2. **确定读者能拿到哪些列。** [第 172–186 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L172) 用 `InstanceSet` 构造读取投影，并更新语义实例与实际列的关联。`CteGenerationResult` 把来源节点 ID、定义、读取列和实例集存放在一起。后面的 JOIN 仍能按日期、地区、VIP 识别同一批分组键。
3. **给当前调用者返回一次读取。** 即使是首次使用，也通过 [`get_sql_data_set()`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L70) 新建一个 SELECT，从没有 schema 的 `SqlTableNode` 读取 `cm_9_cte`。于是上层指数只看到已经算好的列，不必内联分子、分母和除法。

[打开第 8 步](./index.html#8)。下表按实际定义顺序展开。读取投影列数取自 [第 187 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L187)，最终定义列数来自单测完成后的 SQL 计划。二者处于不同阶段。

| 生成顺序 | 定义直接或经子查询读取的来源 | 初始读取投影 | 最终定义列数 |
| --- | --- | ---: | ---: |
| [`sma_10001_cte`](../case-10.sql#L4) | `order_detail`，按下单时间生成指标时间 | 48 | 6 |
| [`sma_10002_cte`](../case-10.sql#L17) | `user`，按注册时间生成指标时间 | 39 | 7 |
| [`cm_8_cte`](../case-10.sql#L31) | 用户 CTE，按分组统计注册数 | 4 | 4 |
| [`cm_9_cte`](../case-10.sql#L60) | 订单 CTE、用户 CTE、注册数 CTE | 4 | 4 |

**过滤落在哪里？** 用户 CTE 同时用于订单补维度和注册计数。把注册日期筛选提前放进去，会改变订单分支能关联到的用户范围。实际 SQL 中，`sma_10002_cte` 只提供列和时间转换，注册日期、地区与 VIP 过滤在 `cm_8_cte` 的定义内。订单的日期限制则在读取 `sma_10001_cte` 之后施加。这些位置来自第 2 篇建好的分支，CTE Visitor 只把截至选中节点的计算取出来命名。

## 2. 第二次读取比率，为什么第 142 行没有停？

[第 9 步回放](./index.html#9)。在 [`_default_handler` 的已有定义分支](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L139) 下断点，很容易猜测它会接住所有重复调用。在 case 10 里，第 142 行实际执行 **0 次**。先看它外面的 [`get_output_data_set`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L218)。

```python
def get_output_data_set(self, node: DataflowPlanNode) -> SqlDataSet:
    if node not in self._node_to_output_data_set:
        result = node.accept(self)
        self._node_to_output_data_set[node] = result
        return result

    return self._node_to_output_data_set[node].with_copied_sql_node()
```

第一次请求 `cm_9` 时，`result` 已经是“读取 `cm_9_cte`”的 `SqlDataSet`。当 [`cao_3` 的循环](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1127) 从指数切换到直接输出的比率，外层缓存已经就绪。它会[复制 SQL 结构，沿用实例集](../../metricflow/dataset/sql_dataset.py#L64)，整个 `node.accept(self)` 都会跳过。因此两处 SELECT 拥有各自的[读取节点](../../metricflow/sql/sql_select_node.py#L164)，同时引用同一个名字。

```mermaid
flowchart TD
    A["get_output_data_set(cm_9)"] --> B{"已缓存 SqlDataSet？"}
    B -->|"首次，指数请求"| C["node.accept · 进入 CTE Visitor"]
    C --> D["递归构造比率计算<br/>保存 cm_9_cte 的定义"]
    D --> E["构造 FROM cm_9_cte 的读取 SELECT"]
    E --> F["缓存并交给指数<br/>读取比率再乘 100"]
    B -->|"再次，报表直接请求"| G["复制缓存中的读取 SELECT"]
    G --> H["直接取 orders_per_signup"]
```

| 观察点 | 本例结果 | 能解释什么 |
| --- | --- | --- |
| `get_output_data_set` 第 227 行 | 54 次，47 次首次访问，7 次命中 | 47 个上游节点各转换一次，重复请求可以提前返回 |
| `_default_handler` 第 139 行 | 48 次检查 | 47 个上游节点加直接 `accept` 的 `wrd_1`。那次入口不经过外层缓存 |
| `_node_to_cte_generation_result` | 4 项，按生成顺序写入 | 只为入选且可提取的节点保存定义与读取信息 |
| `_node_to_output_data_set` | 47 项 | CTE 读取和普通子查询的转换结果都在里面 |

### 7 次命中，分别来自谁？

在 [第 232 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) 停住，沿调用栈回到上一帧查看请求者。如下按实际发生顺序排列。第一次复用发生在构造分母时，那时比率的定义还没生成。

| 次序 | 请求者 | 已缓存的输入 | 原因 |
| ---: | --- | --- | --- |
| 1 | `ctr_1` | `sma_10002` | 注册计数也需要分子已用过的用户 |
| 2 | `cao_3` | `cm_9` | 报表直接显示比率 |
| 3 | `ctr_8` | `sma_10001` | 收入、销量、明细数读取订单 |
| 4 | `pfe_19` | `sma_10002` | 同一分支补用户维度 |
| 5 | `cao_3` | `cm_8` | 报表直接显示注册数 |
| 6 | `ctr_4` | `sma_10001` | 日历明细数读取订单 |
| 7 | `pfe_11` | `sma_10002` | 日历分支也要取用户维度 |

## 3. 四个定义、十一处读取，到底数的是哪条边？

[第 10 步](./index.html#10)。[`generated_cte_nodes()`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L118) 按字典插入顺序返回定义。[转换器第 229–241 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L229) 保留外层 SELECT 的分组、排序和限行等属性，把定义放进 `cte_sources`。

```mermaid
flowchart TD
    T["顶层 SELECT"] -->|"cte_sources 中的一项"| D["SqlCteNode · cm_9_cte"]
    D -->|"select_statement"| S["比率计算 SELECT"]
    T -->|"经 FROM 或 JOIN 的子查询"| I["指数分支"]
    T -->|"经 FROM 或 JOIN 的子查询"| R["直接输出比率"]
    I --> F["SqlTableNode · cm_9_cte"]
    R --> G["另一个 SqlTableNode · cm_9_cte"]
    F -.->|"按名字解析"| D
    G -.->|"按名字解析"| D
```

- **实线读作对象的上游结构，图中压缩了若干 SELECT。** [顶层 SELECT 的父节点](../../metricflow/sql/sql_select_node.py#L109) 依次包括 FROM、各 JOIN 的右侧和 CTE 定义。[定义节点](../../metricflow/sql/sql_cte_node.py#L31) 有一个父节点，指向生成它的计算。
- **虚线读作名字引用。** [`SqlTableNode.create`](../../metricflow/sql/sql_table_node.py#L28) 给读取节点设置 `parent_nodes=()`。沿这个属性走不到定义，必须按别名关联。例如 [`nearest_select_columns`](../../metricflow/sql/sql_table_node.py#L54) 会用 `SqlCteAliasMapping` 查回对应列。

因此可以数图中 `SqlTableNode` 的名字。只统计 FROM 或 JOIN 中的表来源，排除 SELECT、ON 里的列限定名和 WITH 里的定义名。

| 名字 | 在其他 CTE 定义中被读取 | 主查询中被读取 | 合计 |
| --- | ---: | ---: | ---: |
| `sma_10001_cte` | 1，比率分子 | 2，三指标和日历 | 3 |
| `sma_10002_cte` | 2，注册数和比率分子 | 2，三指标和日历 | 4 |
| `cm_8_cte` | 1，比率分母 | 1，直接输出 | 2 |
| `cm_9_cte` | 0 | 2，[指数](../case-10.sql#L156)与[比率](../case-10.sql#L166) | 2 |
| **总计** | **4** | **7** | **11** |

本例首次构造四个读取节点，再复制七次，得到十一处读取。另有三处物理表来源，对应订单、用户和时间脊。加起来正好是下一篇里统计的 **14 个 `SqlTableNode`**。首轮路径计数里 P 出现 7 次，此处用户 CTE 只被读取 4 次，原因是比率和注册数内部的计算已各自集中到一个定义里。

## 4. 在三个断点验证这套解释

**[生成第 187 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L187)。** 此时字典已更新，函数即将返回读取数据集。最后一次停下可以看到 `cm_9_cte` 的三项分组和一项指标。只读现有字段即可，避免在调试器里重新创建 SQL 节点，影响后续 ID。

```python
cte_generation_result.cte_node.cte_alias
[c.column_alias for c in cte_generation_result.select_columns]
[n.cte_alias for n in self.generated_cte_nodes()]
```

**[转换器第 221 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L221)。** 此时递归已经返回，定义收集完毕，还没有挂到顶层。下面依次得到 `47`、`4`、`0`。到 [第 253 行](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L253) 再看第三个表达式则为 `4`。

```python
len(to_sql_cte_visitor._node_to_output_data_set)
len(to_sql_cte_visitor._node_to_cte_generation_result)
len(data_set.sql_node.cte_sources)
```

**[单测第 291 行](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L291)。** 在调试控制台运行，遍历已经优化完成的 SQL 结构。这里统计的是引用出现次数，沿 `parent_nodes` 展开，无需另行递归展开别名。

```python
from collections import Counter

sql_plan = result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan
root = sql_plan.render_node
aliases = {cte.cte_alias for cte in root.cte_sources}
pending = [root]
refs = Counter()
while pending:
    item = pending.pop()
    table = item.as_sql_table_node
    if table is not None and table.sql_table.schema_name is None:
        if table.sql_table.table_name in aliases:
            refs[table.sql_table.table_name] += 1
    pending.extend(item.parent_nodes)
print(sorted(refs.items()))
```

预期输出如下。

```text
[('cm_8_cte', 2), ('cm_9_cte', 2), ('sma_10001_cte', 3), ('sma_10002_cte', 4)]
```

[最后一步](./index.html#11) 可以看到订单定义从 48 列降到 6 列。它供三个读取位置共享，单看一个位置无法决定要保留哪些列。接下来读[第 5 篇 · SQL 优化](../sql-optimization/README.md)，看看优化器怎样汇总不同使用者的需要，再压缩子查询。
