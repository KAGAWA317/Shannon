# Zed 双跳转：本机实测记录（格式确定）

> 本文件是硬性验收项（Prompt 第 9 节）的证据。所有结论来自本机真实点击/真实启动后的编辑器状态，不是推测。

## 环境

- Zed `1.32.0` (`53049128656d3c46bf910399794d78b2ae83c10e`)，`D:/E/Zed/Zed.exe`
- 协议注册：`HKEY_CLASSES_ROOT\zed\shell\open\command` = `"D:\E\Zed\Zed.exe" "%1"`
- 仓库根：`D:/F/ZedProjects/Shannon`

## 结论：可用的 URL 形式

```
zed://file/<盘符>:/<仓库相对路径各段已编码>:<行号>:<列号>
```

实测通过的样本：

| # | URL | 结果 | 证据 |
|---|---|---|---|
| 1 | `zed://file/D:/F/ZedProjects/Shannon/README.md` | 打开 README.md，光标 1:1 | 窗口标题变 `Shannon — README.md`，状态栏 `1:1` |
| 2 | `zed://file/D:/F/ZedProjects/Shannon/go/orchestrator/internal/activities/simple_task.go:100` | 打开并定位 | 状态栏 `100:1`；面包屑 `simple_task.go · func ExecuteSimpleTask` |
| 3 | `zed://file/D:/F/ZedProjects/Shannon/go/orchestrator/internal/activities/simple_task.go:103:7` | 打开并定位到行+列 | 状态栏 `103:7` |
| 4 | `zed://file/C%3A/Users/Administrator/AppData/Local/Temp/sg2%20zed%20test/%E4%B8%AD%E6%96%87%20%E5%90%8D%E5%AD%97%231%2520x.go:4:1` | 打开含空格、中文、`#`、字面 `%20` 的文件并定位 | 窗口标题 `Shannon — 中文 名字#1%20x.go`，状态栏 `4:1`，编辑器内容 `func Probe() {}` |

**关键点**：
- 盘符冒号**编码或不编码都能工作**（样本 4 用 `C%3A`，样本 1–3 用 `D:`）。为稳妥起见成品统一使用**不编码的盘符冒号**（与 Zed 自身文档一致）。
- 行号、列号都支持，形式为 `:line:col`。
- 空格、中文、`#`、字面 `%` 必须**分段百分号编码**：`#`→`%23`，`%`→`%25`，空格→`%20`，中文→UTF-8 百分号。样本 4 证明 Zed 会解码一次，字面 `%20` 不会二次解码。
- 路径分隔符用 `/`。

## 失败方式（已排除）

| 尝试 | 结果 | 原因 |
|---|---|---|
| `cmd //c start "" "zed://file/D:/...:104:1"` | 未打开 | `cmd start` 吞掉了 URL 中的字符（引号/冒号处理），与 Zed 无关。改用 `powershell -NoProfile -Command "Start-Process '<url>'"` 后同一 URL 正常工作。 |
| `zed://file/D:/...:104:1`（经 cmd） | 未打开 | 同上 |

**因此浏览器里 `location.href = url` 或 `<a href="zed://...">` 不受 cmd 影响，是正确路径。**

## 已知无关噪音

状态栏长期显示 `Failed to open /Users/kristoffer/IdeaProjects/Shan…`。这是**旧版 `study-guide/` 页面里硬编码的 macOS 路径**产生的历史错误，一直挂在状态栏，与本轮链接无关（本轮 4 个样本全部成功时它仍在）。

## 浏览器侧实现要点

`study-guide-2/assets/guide.js` 的 `buildZedUrl()`：

1. 只在 `location.protocol === 'file:'` 时生成。
2. 用构建期写入的 `data-repo-root`（从页面目录到仓库根的相对路径）解析出仓库绝对路径；不硬编码盘符、不依赖文件夹名叫 `Shannon`。
3. 拒绝绝对路径、盘符注入、`..` 穿越。
4. 逐段 `encodeURIComponent`，盘符段恢复字面冒号。
5. 输出 `zed://file/<encoded abs path>:<line>:<col>`。

无脚本或协议不可用时，页面上始终保留可手选的 `仓库相对路径:行号` 文本。
