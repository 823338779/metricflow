# 第二次 DFS 怎样把指标依赖变成数据流？

[逐步回放](./index.html#0) · [深入 Visitor 和数据流分支](./branches.md) · [上一篇的求值图](../metric-evaluation-dfs/README.md) · [单测入口](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L256) · [本次源码起点](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L394)

在 `test_10_explain_comprehensive_metric_query` 里，报表既要显示 `orders_per_signup`，又要用它算 `signup_index`。上篇看到比率只有一个求值节点 `drv_0`。这次在 [第 437 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L437) 给它设条件断点，却会停两次。**同一个比率会建两次数据流分支吗？**

只建一次。[第 3 轮](./index.html#3) 用明细数和注册数合成比率分支，记下 `drv_0 → cm_2`。[第 7 轮](./index.html#7) 换了条路径回到 `drv_0`，字典已经有它，直接跳过。[第 13 轮](./index.html#13) 组装顶层输出时，报表和指数引用的是**同一个 `cm_2` 对象**。下面沿着这三轮看生成器、字典和 Visitor 怎样配合。

## 1. 先分清谁返回什么

本例取 2024-01-01 至 2024-01-07 两个地区（`east`、`west`）的 VIP 数据，按地区、日期和 VIP 标记分组，计算七个指标，排序后取前 20 行。运行基于 MetricFlow 提交 `ebaf55c66`。图中编号来自原测试的一次运行，精确编号仅供对照调试器。

```mermaid
flowchart TD
    A["第一次 DFS · 指标求值计划<br/>8 个求值节点，10 条依赖边"] --> B["从 tpl_0 开始第二次 DFS"]
    B --> C["13 次交出路径<br/>8 次转换，5 次跳过"]
    C --> D["_build_query_output_node 返回 cao_1<br/>CombineAggregatedOutputsNode"]
    D --> E["外层 build_plan 添加排序、限行和输出<br/>obl_0 → wrd_0"]
    E --> F["DataflowPlan · dfp_0<br/>顶层 7 路输入"]
    F --> G["SOURCE_SCAN 优化后返回 dfpo_0<br/>顶层 5 路输入，仍输出 7 个指标"]
```

| 对照点 | [第一次 DFS](../../metricflow/metric_evaluation/dfs_me_planner.py#L67) | [第二次 DFS](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L394) |
| --- | --- | --- |
| 已经有什么 | 查询元素和指标定义 | 建好边的 `MetricEvaluationPlan` |
| 怎么遍历 | 显式栈取出元素，缺输入就回栈 | 递归生成器沿依赖边下探，回溯时交出路径 |
| 复用什么 | `MetricQueryElement → MetricQueryNode` | `MetricQueryNode → DataflowPlanNode` |
| 本例观察次数 | 12 次 `pop`，顶层在循环后新建 | 13 次收到路径，最后一次就是顶层 |
| 返回给调用方 | 整张指标求值图 | 顶层分支的末端节点 `cao_1` |

看清 [`_build_query_output_node` 的返回类型](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L290) 很重要。它给出一个 `DataflowPlanNode`，沿 `parent_nodes` 可以找到全部上游。外层 [`DataflowPlanBuilder.build_plan`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L195) 才把这条分支接到输出端，封装、优化并返回 `DataflowPlan`。后续 SQL 转换拿到的是优化后的图。

## 2. 从顶层向下走，为什么先拿到叶子？

沿用上篇的字母，加上 T 代表顶层。下面的箭头读作“依赖于”，行内从左到右是 `source_nodes(...)` 的实测顺序。

```text
T  tpl_0  顶层输出               → I, R, G, Q, L, U, C
I  drv_1  signup_index           → R
R  drv_0  orders_per_signup      → L, U
L  smp_0  order_lines            ┐
U  smp_1  user_signups           │
G  smp_2  gross_revenue          ├─ 没有其他指标输入
Q  smp_3  units_sold             │
C  smp_4  calendar_order_lines   ┘
```

### 2.1 准备遍历状态

[第 394–429 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L394) 先按 `TopLevelQueryLabel` 从 `me_plan_override` 中取到 T。虽然变量名带有 `override`，本例使用的正是 [第 371 行刚建好的计划](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L371)。

| 本轮遍历的状态 | 初值与作用 |
| --- | --- |
| `mutable_path` | [从 `[tpl_0]` 起步](../../metricflow/metric_evaluation/plan/me_path.py#L22)，边列表为空，权重 0。每向下走一条边，权重 [加 1](../../metricflow_semantics/toolkit/mf_graph/path_finding/weight_function.py#L23) |
| `target_nodes=None` | 要交出所有可达路径。后继走完才交出当前路径，包括最后只含 T 的路径 |
| `max_path_weight` | [常量为 100](../../metricflow/metric_evaluation/plan/me_plan.py#L54)，限制单条路径的边数。本例最长为 3，和一共产生多少条路径是两回事 |
| `query_node_to_dataflow_node` | 初始为空。每次 Visitor 成功返回，才把当前求值节点映射到分支末端 |
| `simple_metric_node_cache` | 本次新建的 `ResultCache`，供多个简单指标 Visitor 共用。[两层复用的区别](./branches.md) |
| `nodes_to_output_group_by_metric_instances` | 为空。普通报表的 `output_group_by_metric_instances=False`，这个开关控制把指标用作分组来源的情况，三项普通分组仍然保留 |

### 2.2 生成器每次交出的是什么？

[`find_paths_dfs`](../../metricflow_semantics/toolkit/mf_graph/path_finding/pathfinder.py#L51) 创建 `_DfsTraversal`，最终进入 [`_traverse_dfs`](../../metricflow_semantics/toolkit/mf_graph/path_finding/pathfinder.py#L404)。下面把本例不会进入的指定终点分支、计数和日志略去，保留递归与 `yield` 的次序。

```python
for next_edge, incremental_weight in self._get_valid_next_edges(current_node):
    current_path.append_edge(next_edge, incremental_weight)
    for path in self._traverse_dfs(next_edge.head_node):
        yield path
    current_path.pop_end()

if self._target_nodes is None:
    yield current_path
```

[候选边](../../metricflow_semantics/toolkit/mf_graph/path_finding/pathfinder.py#L364) 从当前节点的出边中选取，沿 `tail_node → head_node` 走到直接依赖。检查针对当前路径的环和权重限制，没有跨路径共用的全局 `visited` 集合。**先递归，后交出当前路径**，这就是本例的后序遍历。

跟着生成器走完最初四轮，注意每次 `yield` 都会暂停，等外面的 `for path in ...` 处理完当前轮才继续。

```text
[T] → [T,I] → [T,I,R] → [T,I,R,L]    ① 交出 L，Builder 建 cm_0
                 ↑ 回退 L，再进 U
                         [T,I,R,U]    ② 交出 U，Builder 建 cm_1
                 [T,I,R]              ③ R 的两个输入已齐，建 cao_0 和 cm_2
       [T,I]                          ④ I 使用 cm_2，建 cm_3
[T] → [T,R] → [T,R,L]                 ⑤ 从另一条边进入 R，仍先交出 L
```

[`append_edge`](../../metricflow_semantics/toolkit/mf_graph/path_finding/graph_path.py#L135) 和 [`pop_end`](../../metricflow_semantics/toolkit/mf_graph/path_finding/graph_path.py#L156) 原地修改同一条路径。13 轮里 `path is mutable_path` 都为真。要记录历史，用 `tuple(n.node_id.str_value for n in path.nodes)` 或 `path.copy()`，直接把 `path` 存进列表会得到多个指向同一对象的引用。

## 3. Builder 怎样消费一条路径？

[第 430–482 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L430) 每轮取路径末节点，检查字典，收集直接输入，再调用 Visitor 并保存结果。以下是对应的简化代码，`paths` 表示上节的生成器，`converted` 对应 `query_node_to_dataflow_node`，省略了检查和本例为假的特殊选项。

```python
converted = {}
for path in paths:
    current = path.nodes[-1]
    if current in converted:
        continue
    inputs = [converted[src] for src in me_plan_override.source_nodes(current)]
    visitor = DataflowPlanBuilder._EvaluationNodeToDataflowNodeConverter(
        dataflow_plan_builder=self,
        filter_spec_factory=filter_spec_factory,
        input_dataflow_plan_nodes=inputs,
        option_set=option_set,
        simple_metric_node_cache=simple_metric_node_cache,
    )
    converted[current] = current.accept(visitor)

return converted[top_level_query_node]
```

### 拆开第 3 轮看，路径和输入是两份数据

| 断点 | 变量 | 实测值 |
| --- | --- | --- |
| [435 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L435) | `path.nodes` | `[tpl_0, drv_1, drv_0]`，记录从哪里走到 R |
| [437 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L437) | `current_query_node` | `drv_0`，此时字典已有 `smp_0 → cm_0`、`smp_1 → cm_1` |
| [442 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L442) | `me_plan_override.source_nodes(current_query_node)` | 有序集合中的 `smp_0` 和 `smp_1`，给出 R 需要的两路直接依赖 |
| [456 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L456) | `input_dataflow_plan_nodes` | `[cm_0, cm_1]`，从字典查到的两个数据流末端 |
| [468 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L468) | `dataflow_plan_node` | `cm_2`，这个节点的直接父节点只有 `cao_0`，而 `cao_0` 的父节点才是 `cm_0` 和 `cm_1` |

`path.nodes[-2]` 是消费比率的指数 I。**不能拿路径前缀当作计算 R 的输入。** 此时分子、分母已经从路径弹出，但它们的分支仍在字典里。[`source_nodes`](../../metricflow/metric_evaluation/plan/me_plan.py#L112) 通过图的 `successors` 找回这两个提供者。若其中任一个还没转换，[第 444 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L444) 会抛出 `MetricFlowInternalError`。

```mermaid
flowchart LR
    L["cm_0<br/>order_lines"] --> A["cao_0<br/>对齐两路聚合输出"]
    U["cm_1<br/>user_signups"] --> A
    A --> R["cm_2<br/>orders_per_signup"]
    R --> I["cm_3<br/>signup_index"]
    I --> T["cao_1<br/>顶层组合"]
    R --> T
    L --> T
    U --> T
```

这张图的箭头表示**数据供给方向**，只画了与比率有关的四个指标。读对象属性时反向追溯，例如 `cm_2.parent_nodes == (cao_0,)`。另外三路 G、Q、C 在第 13 轮也会接入 `cao_1`。

## 4. 13 轮实测记录

用浏览器打开同目录的 `index.html`，按左右方向键逐轮回放。也可以点击表中轮次，直接跳到对应路径。[从准备步骤开始](./index.html#0)。表中的字典大小取自本轮结束后。`[]` 表示确实调用 Visitor，传入的指标分支列表为空。“跳过”表示在检查字典时就执行了 `continue`。

| 轮次 | 本轮路径 | 末节点 | 传给 Visitor 的分支 | 结果 | 字典大小 |
| --- | --- | --- | --- | --- | --- |
| [1](./index.html#1) | T → I → R → L | `smp_0` | `[]` | 新建 `cm_0` | 1 |
| [2](./index.html#2) | T → I → R → U | `smp_1` | `[]` | 新建 `cm_1` | 2 |
| [3](./index.html#3) | T → I → R | `drv_0` | `cm_0`、`cm_1` | 经 `cao_0` 新建 `cm_2` | 3 |
| [4](./index.html#4) | T → I | `drv_1` | `cm_2` | 新建 `cm_3` | 4 |
| [5](./index.html#5) | T → R → L | `smp_0` | 跳过 | 复用 `cm_0` | 4 |
| [6](./index.html#6) | T → R → U | `smp_1` | 跳过 | 复用 `cm_1` | 4 |
| [7](./index.html#7) | T → R | `drv_0` | 跳过 | 复用 `cm_2` | 4 |
| [8](./index.html#8) | T → G | `smp_2` | `[]` | 新建 `cm_4` | 5 |
| [9](./index.html#9) | T → Q | `smp_3` | `[]` | 新建 `cm_5` | 6 |
| [10](./index.html#10) | T → L | `smp_0` | 跳过 | 复用 `cm_0` | 6 |
| [11](./index.html#11) | T → U | `smp_1` | 跳过 | 复用 `cm_1` | 6 |
| [12](./index.html#12) | T → C | `smp_4` | `[]` | 新建 `cm_6` | 7 |
| [13](./index.html#13) | T | `tpl_0` | 按请求顺序取 7 项 | 新建 `cao_1` | 8 |

可以从顶层的七条出边分别数一遍。走 I 得到 `L, U, R, I` 四次，走 R 得到 `L, U, R` 三次，走 G、Q、L、U、C 各一次，回到 T 自己再一次。总计 `4 + 3 + 5 + 1 = 13`。其中 L、U 分别重复两次，R 重复一次，所以只做 `13 − 5 = 8` 次转换。

**为什么已有 R 后还要走第 5、6 轮？** 路径生成器不知道 Builder 的字典。它进入 `T → R` 后，会先递归到 L 和 U，直到第 7 轮才轮到 Builder 检查 R。`continue` 省下的是本轮输入收集和 `accept` 调用。它没有改变生成器接下来要走的边。

还有一个容易混淆的入口。求值计划自带 [`nodes_in_dfs_order()`](../../metricflow/metric_evaluation/plan/me_plan.py#L126)，它把每条路径的末节点放进有序集合，因此只能看到 `L, U, R, I, G, Q, C, T` 八项。这里的 Builder 直接消费 `find_paths_dfs` 交出的路径，保留了同一节点从哪里被再次访问的信息。想看 13 轮的完整过程，断点要设在 Builder 的循环里。

### 第 13 轮为什么只剩 T，却能拿到七个分支？

最短的路径 `[tpl_0]` 对应最多的直接输入。`source_nodes(T)` 按图里保存的后继顺序返回七个节点，Builder 逐个查表。比较这三行即可看清各自的顺序。

```text
字典写入先后      L      U      R      I      G      Q      C
顶层直接依赖      I      R      G      Q      L      U      C
顶层 Visitor 输入 cm_3   cm_2   cm_4   cm_5   cm_0   cm_1   cm_6
```

[顶层 Visitor](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L2766) 把七个分支末端交给 `CombineAggregatedOutputsNode.create`，得到 `cao_1`。第 468 行把 `tpl_0 → cao_1` 写入字典。循环结束，[第 470–482 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L470) 检查顶层输出存在后把它返回。至此已经能沿父节点找到所有分支，但排序、限行和输出节点还没接上。

## 5. 走出第二次 DFS

回到 [外层 `build_plan`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L209)，`metrics_output_node` 就是 `cao_1`。本例没有额外的输出选列、别名、维值映射绑定或目标表。

1. [`build_sink_node`](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L1072) 接上 `OrderByLimitNode`，按日期升序、收入降序、地区升序取前 20 行，再接 `WriteToResultDataTableNode`。排序和限行作用于整个报表。
2. [第 241 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L241) 用 `sink_nodes=[wrd_0]` 构造 `dfp_0`，根部为 `cao_1 → obl_0 → wrd_0`。`DataflowPlan` 通过这一个 sink 持有全部上游引用。
3. [第 243 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L243) 应用 `SOURCE_SCAN`，输出 `dfpo_0`。顶层由七路变成五路，收入、销量、直接输出的明细行数共用一路。之后 [Engine](../../metricflow/engine/metricflow_engine.py#L688) 才按 `O5` 和 `INPUT_ORDER` 转换、渲染 SQL。`explain()` 不执行这条 SQL。

继续读 [Visitor 如何把一项指标变成一条分支](./branches.md)，可以逐个核对 L 和 U 的选源差异、R 的中间节点、C 的时间脊，以及 [优化前](./index.html#14) 和 [优化后](./index.html#15) 的实际父节点。

## 6. 用原单测复核

在 MetricFlow 根目录运行。若当前目录是服务项目，先执行 `Set-Location vendor/metricflow`。以下 PowerShell 写法适用于通过 `uv tool` 安装 Hatch 的环境。

```powershell
$hatch = Join-Path (uv tool dir --bin) 'hatch.exe'
& $hatch run dev-env:pytest -q custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query
```

**断点一，记录所有路径。** 在 [437 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L437) 停住，先不加条件。下面三个表达式依次显示路径、是否跳过、写入前的字典大小。若只关注 R，设置断点条件 `current_query_node.node_id.str_value == "drv_0"`，两次的结果分别是 `False, 2` 和 `True, 4`。

```python
tuple(n.node_id.str_value for n in path.nodes)
current_query_node in query_node_to_dataflow_node
len(query_node_to_dataflow_node)
```

**断点二，看输入怎样变成输出。** [468 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L468) 只停八次。看到 `drv_0` 时，下面三行依次得到 `['cm_0', 'cm_1']`、`'cm_2'`、`['cao_0']`。求值节点 ID 取 `.str_value`，数据流节点 ID 取 `.id_str`。

```python
[n.node_id.id_str for n in input_dataflow_plan_nodes]
dataflow_plan_node.node_id.id_str
[n.node_id.id_str for n in dataflow_plan_node.parent_nodes]
```

**断点三，验证是否真的共享对象。** 在 [482 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L482) 执行下面的代码。三个 `is` 在本例均为 `True`。这里使用本例的七项输入顺序，优化后顺序已经变化。

```python
index, ratio, revenue, units, lines, signups, calendar = output_node.parent_nodes
assert index.parent_node is ratio
assert ratio.parent_node.parent_nodes[0] is lines
assert ratio.parent_node.parent_nodes[1] is signups
```

**断点四，比较两份计划。** 在 [245 行](../../metricflow/dataflow/builder/dataflow_plan_builder.py#L245) 看 `plan` 和 `optimized_plan`。本例从写出节点向上两层，恰好经过排序节点到达顶层组合节点。打印结果应分别为 `dfp_0 cao_1 7` 和 `dfpo_0 cao_3 5`。

```python
for candidate in (plan, optimized_plan):
    combine = candidate.sink_node.parent_nodes[0].parent_nodes[0]
    print(candidate.dag_id.id_str, combine.node_id.id_str, len(combine.parent_nodes))
```

[原测试的断言](../../custom_tests/rendered_query_1/test_rendered_query_1.py#L294) 主要检查最终 SQL。这里的路径顺序、节点编号、对象身份来自对同一次规划过程的额外观察，后续版本调整优化器时可用上述断点重新核对。
