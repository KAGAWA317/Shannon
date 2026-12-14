# content/ — 页面内容源规范

这里存放生成正式 HTML 的**唯一输入**。`tools/pages.py` 读取本目录并渲染到 `study-guide-2/` 对应路径；`tools/guide.py build` 是唯一构建入口。

> 内容源只写稳定 ID，**不写行号**。行号由 `verify-targets` 从最终源码解析，`build` 时注入。

## 目录

```
content/
  site.json            站点标题、顶栏、11 个模块定义
  pages/*.json         每个页面一个文件；文件名 = 模块号-页面名.json
  targets.json         双跳转目标清单（代码侧）
  notes.json           批注映射（note_id → 文件；note 首行由源码里的 [SG2:id] 定位）
```

## 页面 JSON

```json
{
  "id": "02-simple-task",
  "path": "study-guide-2/02-traces/simple-task.html",
  "module": "02",
  "nav_order": 10,
  "nav_title": "一次普通任务",
  "title": "一次普通任务：从提交到看到答案",
  "lede": "一句话说明这条路线成立的条件。",
  "crumbs": [["执行链路", "study-guide-2/02-traces/index.html"], ["一次普通任务", null]],
  "prev": {"path": "study-guide-2/02-traces/index.html", "label": "执行链路"},
  "next": null,
  "blocks": [ ... ]
}
```

- `path` 相对仓库根，必须以 `study-guide-2/` 开头。
- `module` 用两位字符串，必须在 `site.json` 的 modules 里。
- `nav_order` 决定侧边栏顺序，同模块内唯一。

## 块类型

| type | 字段 | 用途 |
|---|---|---|
| `h2` / `h3` / `h4` | `text` | 小节标题 |
| `p` | `text` | 普通段落 |
| `lede` | `text` | 导语（只用于页面开头，通常用页面级 `lede`） |
| `ul` / `ol` | `items: [string]` | 列表 |
| `table` | `head: [string]`, `rows: [[string]]`, `caption?` | 表格；宽表自动局部滚动 |
| `callout` | `variant?`(`key`/`warn`), `title?`, `text` | 提示块 |
| `figure` | `file`(相对 assets/), `caption?`, `scroll?` | 内联 SVG 图 |
| `excerpt` | `head`, `code` | 短源码摘录（只用于确实必要的小片段） |
| `step` | 见下 | 阅读步骤，带双入口 |
| `grid` | `items: [{title, desc, href}]` | 卡片入口 |
| `hr` | — | 分隔线 |
| `html` | `text` | 原始 HTML，仅构建者自用，内容稿避免 |

行内标记只支持 `` `code` ``、`**bold**`、`[text](href)`。

### step 块

```json
{
  "type": "step",
  "id": "s1",
  "title": "这一步读者要弄懂的那一个变化",
  "text": ["从上一处接过什么；本次只看哪个变化；忽略什么条件会误判。"],
  "branch": {"when": "如果……", "text": "改道去哪"},
  "note_target": "gw.route-register",
  "code_target": "gw.route-register",
  "skip": "这次先跳过某分支，因为……",
  "after": ["读完之后，下一处去哪。"],
  "figure": {"file": "diagrams/x.svg", "caption": "..."}
}
```

- `note_target`：`notes.json` 里的 `note_id`（源码里 `[SG2:...]` 的首行）。
- `code_target`：`targets.json` 里的 `target_id`（这一步真正讨论的语句）。
- 两个目标**必须落在不同行**；不能都指函数头。
- 一个页面内 `id` 唯一（`s1`、`s2`…），用于锚点。

## targets.json

```json
{
  "target_id": "simple.call-core",
  "note_id": "simple.choose-forced-tools",
  "path": "go/orchestrator/internal/activities/simple_task.go",
  "lang": "go",
  "kind": "call",
  "scope": {"package": "activities", "function": "ExecuteSimpleTask"},
  "snippet": "agentResult, err = executeAgentCore(ctx, agentInput, logger)",
  "parent_condition": null
}
```

- `kind`：`decl` / `call` / `condition` / `assign` / `return` / `wait`。
- `scope.function` 必填（Rust 可给 `impl` 与方法名）；用于同名调用消歧。
- `snippet` 必须逐字来自当前源码（允许跨行，用 `\n`）。
- `parent_condition`：同一函数内多处近似语句时，写父级 `if/case` 的原文片段。

## notes.json

```json
{"path": "go/.../simple_task.go", "note_id": "simple.choose-forced-tools", "target_id": "simple.choose-forced-tools"}
```

`note_id` 必须与源码中 `[SG2:<note_id>]` 完全一致且在文件内唯一。

## 页面之间的链接

- `crumbs` / `prev` / `next` 用仓库根相对路径（`study-guide-2/...`）。
- `grid.items[].href` 可写 `study-guide-2/...`（仓库根相对），也可写 `02-traces/index.html`（站点根相对，渲染器会自动补前缀）。

## 写作要求（摘要）

- 中文白话，先说结论再解释原因；每段讲「谁在什么条件下做了什么、为什么、忽略会误判什么、接下来谁受影响」。
- 禁止最小实现、练习、伪代码、逐行翻译、空泛套话。
- 删除检查：删掉一句，理解没有损失，就删。
- 一个决定只给一份主解释；其他页面引用同一 `note_target` 即可，不复制长文。

## 构建与检查

```bash
python study-guide-2/tools/guide.py verify-targets \
  --targets study-guide-2/content/targets.json \
  --notes study-guide-2/content/notes.json \
  --out study-guide-2/_work/targets-report.json
python study-guide-2/tools/guide.py build
python study-guide-2/tools/guide.py check-html --out study-guide-2/_work/reports/check-html.json
```
