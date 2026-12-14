# B6 浏览器层与离线可用性审计 · study-guide-2

- 对象：`D:/F/ZedProjects/Shannon/study-guide-2`（18 个 HTML 页面，13:20 重建版本）
- 方式：真实浏览器打开 `file:///D:/F/ZedProjects/Shannon/study-guide-2/index.html`，**未启动任何 HTTP 服务**，未登录、未访问外网
- 浏览器：HeadlessChrome 158 / Edge 158（Windows NT 10.0; Win64; x64），`location.protocol === "file:"`
- 数据：`pages.jsonl`（逐页）、`raw1..3.jsonl`（DOM 原始采集）、`theme.json`、`theme_nojs_kbd.json`、`extra.json`、`collect.js`（页内采集脚本）

## 一、汇总

| 指标 | 值 |
|---|---|
| 页面数 | 18 |
| 总链接数 `<a>` | 1128 |
| `zed://` 链接数 | 202 |
| 格式不合 `:\d+:\d+$` 的 zed 链接 | 0 |
| 指向不存在锚点的 `#` 链接 | 0 |
| 外部资源（img/link/script 的 http(s)） | 0 |
| zed 目标文件不存在/行号越界 | 0 |
| 导航跳转成功页数 | 18/18 |

`data-path` 按钮总数 = 202，与 zed 链接数 202 完全相等；`data-zed-unavailable="1"` 的回落按钮 = 0。即：在 `file:` 下仓库根全部解析成功，没有一条链接退回 `#`。

## 二、逐页

| 页面 | a 总数 | zed | 格式坏 | 死锚点 | 页内锚点 | 外部资源 | 导航 |
|---|---:|---:|---:|---:|---:|---:|---|
| index.html | 32 | 0 | 0 | 0 | 1 | 0 | ✅ |
| 01-architecture/index.html | 43 | 6 | 0 | 0 | 11 | 0 | ✅ |
| 02-traces/index.html | 33 | 0 | 0 | 0 | 1 | 0 | ✅ |
| 02-traces/simple-task.html | 207 | 58 | 0 | 0 | 120 | 0 | ✅ |
| 02-traces/dag.html | 56 | 10 | 0 | 0 | 19 | 0 | ✅ |
| 02-traces/research.html | 56 | 10 | 0 | 0 | 19 | 0 | ✅ |
| 02-traces/streaming.html | 55 | 10 | 0 | 0 | 19 | 0 | ✅ |
| 02-traces/swarm.html | 44 | 6 | 0 | 0 | 11 | 0 | ✅ |
| 02-traces/tools.html | 64 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 03-gateway/index.html | 60 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 04-orchestrator/index.html | 62 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 05-workflows/index.html | 62 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 06-activities/index.html | 63 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 07-agent-core/index.html | 59 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 08-llm-service/index.html | 61 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 09-cross-cutting/index.html | 61 | 12 | 0 | 0 | 23 | 0 | ✅ |
| 10-tradeoffs/index.html | 41 | 6 | 0 | 0 | 11 | 0 | ✅ |
| 11-book-index/index.html | 69 | 0 | 0 | 0 | 1 | 0 | ✅ |

说明：index、02-traces/index、11-book-index 三页本来就没有 `data-path` 按钮（导航/索引页），zed=0 属预期，不是缺链。

## 三、zed 链接目标核对

把每条 `href` 里的路径解出来（`zed://file/` 前缀剥离 + percent-decode + 尾部 `:line:col` 拆分），用 `os.path.exists` 与行数逐条比对：

- 可解析的 zed 链接：202
- 目标文件不存在：0
- 目标是目录：0
- 行号超过文件行数：0
- 无法解析出 `line:col`：0

**前 5 个坏链：无（0 个）。** 抽查样本：

```
zed://file/D:/F/ZedProjects/Shannon/go/orchestrator/internal/workflows/strategies/dag.go:117:1
zed://file/D:/F/ZedProjects/Shannon/go/orchestrator/internal/workflows/strategies/dag.go:119:1
zed://file/D:/F/ZedProjects/Shannon/go/orchestrator/internal/workflows/strategies/dag.go:332:1
```

路径编码保留了盘符冒号与分隔符，中文与空格按段 `encodeURIComponent`，解码后与本机文件一一对上。

## 四、导航

18 个页面逐个点面包屑（`.crumbs a`）或步进链接（`.stepnav a[rel=prev]`），再 `history.back()` 回退：

- 前进跳转成功：18/18（`location.pathname` 变化且落在 `.html`）
- `history.back` 回到原页：18/18
- index.html 无面包屑，改点顶栏「执行链路」→ `02-traces/index.html`，成功
- 除首页外的 17 个页面（9 个章节页 + 02-traces/index + 6 个 trace 页 + 11-book-index）都点面包屑/步进返回上一级，全部落在真实 `.html`，无 404、无空白页

## 五、明暗主题

CSS 变量在 `:root` 与 `html[data-theme]` 上都已定义，实测三种状态（01-architecture，另在 index 与 11-book-index 复现同样结果）：

| 状态 | `--fg` | `--bg` | body 计算色 | 按钮文案 |
|---|---|---|---|---|
| auto（系统浅色） | `#1c1f23` | `#ffffff` | bg `rgb(255,255,255)` / fg `rgb(28,31,35)` | 主题：跟随系统 |
| light（强制） | `#1c1f23` | `#ffffff` | bg `rgb(255,255,255)` | 主题：浅色 |
| dark（强制） | `#e6e8eb` | `#16181c` | bg `rgb(22,24,28)` / fg `rgb(230,232,235)` | 主题：深色 |
| auto + 模拟 `prefers-color-scheme: dark` | `#e6e8eb` | `#16181c` | bg `rgb(22, 24, 28)` | 主题：跟随系统 |

- 切换顺序 auto → light → dark → auto 一轮三步均生效，变量与 body 计算样式同步变化，无「同一颜色两套主题」的假切换。
- 选择写入 `localStorage['sg2-theme']`，在 01 页设为 `dark` 后跳到 03-gateway 页，`data-theme` 仍为 `dark`（跨页保持有效，`file:` 下 localStorage 可用）。
- `--line` / `--accent` / `--fg-soft` 等成对定义，未发现缺失变量（缺失会拿到空串，实测全部有值）。

## 六、无 JS 退化

用 CDP `Emulation.setScriptExecutionDisabled(true)` 真禁用脚本后重载 01-architecture/index.html：

- `document.body.innerText` 长度 **4196** 字符，正文完整（h1：全局架构：一次任务跨过哪些进程）
- 仍可见 `path:line` 文本 **6** 处，例如 `go/orchestrator/internal/registry/registry.go:113`
- `a[data-path]` 共 6 个，`href` 保持 `#`（脚本未运行就不生成 zed 链接，符合 guide.js 的降级设计）
- 样式表为本地 `assets/style.css`，禁用脚本后仍是白底黑字（`rgb(255, 255, 255)`），不依赖 JS 上色

结论：即使 JS 全禁，正文、标题、路径行号都可读可手选，只是不能一键跳 Zed。

## 七、键盘可达性

以 02-traces/simple-task.html 实测（该页 207 个链接 + 1 个主题按钮）：

- 可聚焦元素 208 个（`a[href]` 207 + `button` 1）
- `tabindex="-1"` 元素 0 个，无「链接被排除出 Tab 序」的情况
- 连续按 6 次 Tab，焦点顺序：跳到正文 → Shannon 源码研读 Study Guide 2 → 首页 → 执行链路 → 架构 → 按书章
- 6 次焦点全部落在可见链接上（`visible: true`），首个是「跳到正文」跳转链接

## 八、问题清单（按页）

无阻断性问题。以下为需要知情的点，不是缺陷：

| 页面 | 观察 |
|---|---|
| index.html / 02-traces/index.html / 11-book-index/index.html | 无 `data-path` 按钮，故 zed=0；导航与索引链接正常。 |
| 02-traces/simple-task.html | 单页 58 个 zed 链接、120 个页内锚点，全部有效；密度最高，渲染与跳转未见异常。 |
| 全站 | 无 `<img>`、无远程字体、CSS 内无 `url(http…)`/`@import`；页面里出现的 `http://www.w3.org/2000/svg` 只是内联 SVG 的 `xmlns`，不产生网络请求。 |
| 全站 | 锚点（`#main`、`#s1..#s5`、目录）全部命中真实元素，死锚点 0。 |

## 九、方法与限制

- 只用真实浏览器 + `file://` 打开；未起 HTTP server、未发外部请求、未修改仓库内任何页面文件（仅写 `_work/tasks/B6.browser.audit/1/`）。
- zed 的**协议唤起**（是否真把 Zed 拉起来）不在本轮范围：浏览器层只能验证 `href` 正确、目标文件与行号存在；`zed://` 处理程序需在系统侧另测。
- 剪贴板复制未做端到端验证（headless 下权限模型不同），本轮不作结论。
