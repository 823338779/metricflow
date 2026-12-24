# 第 4 篇 · 20 个节点被重复访问，为什么只写 4 个 CTE？

[系列总览](../README.md) · [第 3 篇 · 数据流转 SQL](../dataflow-to-sql/README.md) · [逐步回放](./index.html#0) · [定义与引用的源码细节](./references.md) · [第 5 篇 · SQL 优化](../sql-optimization/README.md)

打开 [case 10 的实际 SQL](../case-10.sql)，搜索 `FROM cm_9_cte`。第一处把 `orders_per_signup` 乘以 100，第二处直接输出这个比率。报表需要两列，SQL 里除法只写了一份。负责保留这份计算的是 `WITH` 里的公共表表达式（CTE）。

再看分子 `order_lines`。它也出现在比率和报表中，为什么找不到 `cm_7_cte`？答案要分两步看。**先看第 2 篇的优化怎样改变了共享关系，再看 SQL 转换器沿每条路径会在哪里停下。** 本篇跟踪 [同一条单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)，源码基于 `2fe7b184e`。编号来自本次运行，调试时可按指标名和上下游对应。

## 1. 把 CTE 放回第 3 篇的调用过程

[单测](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L288) 请求 `O5`。[优化配置](../../metricflow/sql/optimizer/optimization_levels.py#L66) 既开启 `allow_cte`，又给出三项 SQL 优化器。CTE 的筛选发生在递归转 SQL **之前**，定义与引用在递归**过程中**生成，三项优化在顶层 SELECT 收齐定义**之后**执行。本篇是将第 3 篇中的一次转换展开看。

```mermaid
flowchart TD
    A["第 2 篇末尾 · dfpo_0<br/>48 个不同节点，sink 为 wrd_1"] --> B["第 3 篇 · convert_to_sql_plan"]
    B --> C["允许 CTE 时分析共享分支<br/>本例选中 4 个节点"]
    C --> D["convert_using_specifics"]
    D --> E["递归构造 SqlDataSet<br/>为选中节点保存定义，返回按名读取的 SELECT"]
    E --> F["将 4 个定义挂到顶层 SELECT<br/>共 77 个 SQL 节点"]
    F --> G["第 5 篇 · 裁列、合并子查询、简化别名<br/>42 个 SQL 节点"]
    G --> H["封装 SqlPlan，之后才渲染文本"]
```

[`convert_to_sql_plan`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L129) 调用 [`_get_nodes_to_convert_to_cte`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L283)。此时只有写出节点 `wrd_1`，它用 [`as_plan()`](../../metricflow/dataflow/dataflow_plan.py#L45) 临时包装成计划，仍然引用原来的节点。本轮分析不改写数据流图。选中集合非空时，[转换器](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L202) 使用 `DataflowNodeToSqlCteVisitor`，空集才走普通子查询 Visitor。

### 三个阶段，三种“共享”

| 回看哪一处 | 判断依据 | 同一条比率在这里如何表示 |
| --- | --- | --- |
| [第二次 DFS 的字典](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L437) | 求值节点是否已转换 | `drv_0` 对应同一个 `cm_2`，指数和报表共用 |
| [SOURCE_SCAN 优化后的图](../dataflow-plan-dfs/branches.md) | 哪些分支可以合并计算 | 比率变为 `cm_9`，内部用 `cm_7` 与 `cm_8`。报表直接展示的明细数并入 `cm_15` |
| [本篇的公共分支分析](../../metricflow/dataflow/dataflow_plan_analyzer.py#L24) | 沿优化后图的多条路径，哪些重复节点最先被碰到 | 选择 `cm_9` 定义一次，指数和报表各引用 `cm_9_cte` 一次 |

这个过程只决定 SQL 的写法。数据库是否物化 CTE、实际读表几次，不在本次 `explain()` 的观察范围内。

## 2. 从五路输出数到七次访问

[打开第 1 步](./index.html#1)。从 `wrd_1 → obl_1 → cao_3` 开始，依次进入指数、比率、三指标合并分支、注册数、日历明细数。下图的箭头表示沿 `parent_nodes` **从使用者找输入**。图中省略选列、筛选、聚合等单输入链，也省略仅由日历分支使用的时间脊。D、P 分别表示经过时间转换的订单数据和用户数据。

```mermaid
flowchart TD
    A["cao_3 · 顶层五路"] --> I["cm_10 · I 指数"]
    A --> R["cm_9 · R 比率"]
    I --> R
    R --> X["cao_2 · 对齐分子和分母"]
    X --> L["cm_7 · L 明细数"]
    X --> U["cm_8 · U 注册数"]
    A --> M["cm_15 · G、Q、L"]
    A --> U
    A --> C["cm_13 · C 日历明细数"]
    L --> D["sma_10001 · D 订单"]
    L --> P["sma_10002 · P 用户"]
    U --> P
    M --> D
    M --> P
    C --> D
    C --> P
    D --> O["rss_10001 · order_detail"]
    P --> V["rss_10004 · user"]
```

第一遍让所有路径都走到底。下表的数字是每个顶层分支分别贡献的到达次数。可以先遮住最后一行，试着手算 P。

| 从 `cao_3` 的哪一路进入 | R 比率 | `cm_7` 分子 | U 注册数 | D 订单 | P 用户 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `cm_10` 指数 | 1 | 1 | 1 | 1 | 2 |
| `cm_9` 比率 | 1 | 1 | 1 | 1 | 2 |
| `cm_15` 收入、销量、明细数 | 0 | 0 | 0 | 1 | 1 |
| `cm_8` 注册数 | 0 | 0 | 1 | 0 | 1 |
| `cm_13` 日历明细数 | 0 | 0 | 0 | 1 | 1 |
| **总到达次数** | **2** | **2** | **3** | **4** | **7** |

为什么指数这一路对用户表贡献两次？比率分子要给订单补上地区、VIP，分母又要按注册日期统计用户。两条路径都经过 P。直接请求比率再贡献两次，另三路各贡献一次，合计 `2 + 2 + 1 + 1 + 1 = 7`。P 的直接使用者只有四个，即 `pfe_0`、`ctr_1`、`pfe_19`、`pfe_11`。路径数和直接使用者数统计的对象不同。

## 3. 一轮为什么做两遍 DFS？

[`_find_largest_common_branches`](../../metricflow/dataflow/dataflow_plan_analyzer.py#L62) 把两种 Visitor 串在一起。二者都利用 [默认分派](../../metricflow/dataflow/dataflow_plan_visitor.py#L157) 处理不同类型的节点。下面保留本轮最重要的条件，省去类型声明和 Visitor 包装。

```python
def count_paths(node):
    for parent in node.parent_nodes:
        count_paths(parent)
    counts[node] += 1

def find_roots(node):
    if counts[node] > 1:
        chosen.add(node)
        return
    for parent in node.parent_nodes:
        find_roots(parent)

# 本轮所有起点共用一份计数。第二遍等所有起点数完才开始。
counts = defaultdict(int)
chosen = MutableOrderedSet()
for root in roots:
    count_paths(root)
for root in roots:
    find_roots(root)
```

**第一遍，完整计数。** [第 106–108 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L106) 先递归到输入，再给当前节点加一。没有 `visited` 去重，所以第二次经过 R 时，它的全部上游都会再算一次。第 1 轮有 [88 次到达、48 个不同节点](./index.html#2)。其中 20 个计数大于 1，包括两个读表节点、分子的聚合、比率的组合节点等。

**第二遍，只取每条路径最先遇到的重复节点。** [第 129–137 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L129) 在进入上游前就检查是否重复。当前节点一旦命中，就能连同其全部上游作为一条共享分支返回。这里的“最大”指从当前起点往上游走，尽早覆盖整条共享分支。即使读表节点被访问七次，也不一定选中它。

[第 1 轮的 7 次停止](./index.html#3) 在调试器中按这个顺序出现。

| 进入的顶层分支 | 在哪些节点停止 | 为什么停在这里 |
| --- | --- | --- |
| 指数 `cm_10` | `cm_9` | 指数本身只出现一次，追到比率时发现已计两次 |
| 比率 `cm_9` | `cm_9` | 顶层也直接要比率，进入分支就命中 |
| 三指标 `cm_15` | `sma_10001`、`sma_10002` | 沿订单主支与用户关联侧各找到一个公共起点 |
| 注册数 `cm_8` | `cm_8` | 直接输出注册数的路径没有经过比率 |
| 日历明细数 `cm_13` | `sma_10001`、`sma_10002` | 订单和用户再次命中，时间脊那一路走到底仍未命中 |

7 次停止按首次遇见的顺序去重，得到 `cm_9, sma_10001, sma_10002, cm_8`。这里有两个容易混淆的结果。

- **为什么 `cm_7` 没被选中？** 两条到达它的路径都先遇到 `cm_9` 并停止。报表直接输出的明细数走 `cm_15`，没有第三条独立路径到 `cm_7`。下一轮从 `cm_9` 只出发一次，`cm_7` 的计数随即降为 1。
- **为什么 `cm_8` 反而被选中？** 追踪比率时同样停在 `cm_9`，但顶层还直接请求注册数。停止只对当前路径有效，独立的 `cao_3 → cm_8` 仍然会命中。类似地，通向读表节点的每条路径都先遇到它的时间转换节点。

## 4. 第一轮已选齐四项，为什么还跑三轮？

在 [第 41–49 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L41) 看两个集合。`all_common_branches` 负责累计，`branch_roots_to_scan` 只保留上一轮选中的起点。每轮重建计数器，上一轮沿多少条路径找到这个起点都不再影响它作为起点出发的次数。

| 轮次 | 起点 | 总到达 / 不同节点 | 重复节点数 | 第二遍停止次数 | 本轮选中，按顺序 |
| --- | --- | ---: | ---: | ---: | --- |
| [1](./index.html#3) | `wrd_1` | 88 / 48 | 20 | 7 | R、D、P、U |
| [2](./index.html#4) | R、D、P、U | 34 / 20 | 10 | 6 | D、P、U |
| [3](./index.html#5) | D、P、U | 12 / 10 | 2 | 2 | P |
| [4](./index.html#6) | P | 2 / 2 | 0 | 0 | 空，返回累计的四项 |

第 2 轮把 R、D、P、U 各当作一次独立入口。P 依次从 R 的分子、R 的分母、P 自己、U 的起点到达，共四次。第 3 轮 P 只从自己和 U 到达。第 4 轮只剩 P 到读用户表的单链，每个节点都恰好一次。**退出条件是本轮选中集合为空**，累计集合从第 2 轮起就一直没变。

为什么通用算法要做这件事？假设两条输出都经过 X，X 内部分成 A、B，两者又都读取 Y。第一轮两路在 X 就停下，第二轮从 X 重新出发才能发现 Y。这就是继续分析的价值。本例恰好首轮已找齐。源码另设 [十轮保护上限](../../metricflow/dataflow/dataflow_plan_analyzer.py#L21)，耗尽会记录警告并返回已经选出的部分。可对照仓库里的[多轮示例与边界讨论](../../算法讲解/cte-多轮查找与出度法讨论.md)。

## 5. 选中顺序与 SQL 定义顺序为什么不同？

分析沿使用者找输入，转换则要等输入转换完才生成当前定义。两者之间还有一步 [`frozenset(...)`](../../metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L294)，只用来判断成员资格。不要依赖它的打印顺序推测 SQL 的顺序。

```text
分析首次选中     R  →  D  →  P  →  U
生成 WITH 定义   D  →  P  →  U  →  R
```

比率引用注册数，注册数又引用经过时间转换的用户。转换器在递归返回时已经有可供引用的上游定义。接下来读 [4 个定义如何变成 11 处读取](./references.md)，尤其留意为何第 2 次遇见比率时，`_default_handler` 里的“已有 CTE”分支一次都没走。

## 6. 三个断点复现筛选结果

在 `vendor/metricflow` 目录用 Hatch 单独运行 [case 10](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256)，在调试器中对照下面的源码行。原测试断言检查 SQL 行为，本篇内部计数来自额外跟踪。

```powershell
$hatch = Join-Path (uv tool dir --bin) 'hatch.exe'
& $hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

**[第 79 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L79) 看计数。** 第 1 轮首行得到 `(88, 48, 20)`。第二行按需查看每个重复节点的次数，尤其注意 `cm_7` 与 `cm_8`。

```python
sum(node_to_common_count.values()), len(node_to_common_count), len(common_nodes)
{n.node_id.id_str: count for n, count in node_to_common_count.items() if count > 1}
```

**[第 130 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L130) 看停止点。** 读取 `node.node_id.id_str`。本例总共停 `7 + 6 + 2 = 15` 次。只关心分子时给该行加条件 `node.node_id.id_str == "cm_7"`，此处一次都不会停。换到计数 Visitor 的 [第 108 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L108) 用同样条件，就能看到第 1 轮两次、第 2 轮一次。

**[第 44 行](../../metricflow/dataflow/dataflow_plan_analyzer.py#L44) 看轮次。** 这里本轮结果已经返回，累计集合尚未更新。四次停下时第二行长度依次为 `4, 3, 1, 0`，第三行依次为 `0, 4, 4, 4`。

```python
[n.node_id.id_str for n in branch_roots_to_scan]
[n.node_id.id_str for n in largest_common_branches]
[n.node_id.id_str for n in all_common_branches]
```

[继续跟踪 CTE 引用](./references.md) · [下一篇 · 这些 SQL 节点怎样被优化](../sql-optimization/README.md)
