# Shannon 源码研读 · Study Guide 2

这套导读按**真实执行链路**组织，不按目录树，也不按书本章节。每一页都指向当前工作树里真实存在的语句；行号由工具从最终源码算出，不手写。

## 打开

双击 `study-guide-2/index.html`，或在本机浏览器地址栏打开：

```
file:///<仓库绝对路径>/study-guide-2/index.html
```

不需要启动任何服务、不需要联网。页面样式、脚本、图全部在本地。

推荐顺序：首页 →「从一次普通任务开始」→ `02-traces/simple-task.html`。这条路线是样板，后续每条路线都能独立从头读到尾。

## 两个入口

每个阅读步骤给两个按钮：

- **阅读源码批注**：跳到该步骤对应 `[SG2:...]` 批注的第一行。
- **直达关键代码**：跳到这一步真正讨论的语句（条件、调用、赋值、返回或等待）。

按钮旁边同时显示可手选的 `仓库相对路径:行号`。Zed 协议不可用、浏览器拦截协议或脚本被禁用时，复制这段文本到编辑器同样能定位。

## 目录

```
study-guide-2/
  index.html                 首页
  01-architecture/           全局架构
  02-traces/                 执行链路（simple-task 为样板）
  03-gateway/ … 11-book-index/
  assets/                    本地样式、跳转脚本、SVG 图
  content/                   页面内容源、目标清单、批注映射
  tools/                     定位、构建、检查、合并、批注工具
  _work/                     作者用的证据、计划、变更日志与断点信息
```

`content/` 是唯一输入，模块目录下的 HTML 是生成物。不要手改生成物。

## 代码移动后：只重算链接

源码改动后，**不要重新插批注**，只重算行号并重建页面：

```bash
cd <仓库根>

# 1) 从当前源码重新解析所有双跳转目标
python study-guide-2/tools/guide.py verify-targets \
  --targets study-guide-2/content/targets.json \
  --notes study-guide-2/content/notes.json \
  --out study-guide-2/_work/targets-report.json

# 2) 渲染页面（报告里的文件 hash 与当前源码不一致会拒绝构建）
python study-guide-2/tools/guide.py build

# 3) 检查成品：断链、远程资源、按钮属性、行号一致性
python study-guide-2/tools/guide.py check-html \
  --out study-guide-2/_work/reports/check-html.json
```

如果 `verify-targets` 报零命中、多解或作用域错，说明目标语句真的变了：先修 `content/targets.json` 里的 `snippet/scope/parent_condition`，再重建。工具不会用「第 N 次出现」「最近一行」兜底。

## 工具

`tools/guide.py` 是统一离线入口。除 `apply` 与 `rollback --execute` 外，所有子命令只读源码。

| 命令 | 作用 |
|---|---|
| `python study-guide-2/tools/guide.py locate --target <json>` | 解析单个目标，输出唯一行号、作用域、语句类型 |
| `python study-guide-2/tools/guide.py verify-targets …` | 批量解析并检查重复指向 |
| `python study-guide-2/tools/guide.py inventory …` | 只读盘点源码里的 `[SG2:...]` 与历史教学标记 |
| `python study-guide-2/tools/guide.py plan --plan <json> [--out <json>]` | 预演批注批次：精确插入点、前后 hash、语法核验、可逆性（不写源码） |
| `python study-guide-2/tools/guide.py check-plan --plan <json>` | 只核对计划，用退出码表结果；不写任何文件 |
| `python study-guide-2/tools/guide.py apply --batch <ID>` | 应用已预审批次；唯一写源码入口，重复运行不重复插入 |
| `python study-guide-2/tools/guide.py rollback --batch <ID> [--execute]` | 撤销指定批次；默认预演，`--execute` 才写盘 |
| `python study-guide-2/tools/guide.py check` | 只读检查成品页面（`check-html` 的别名，两者输出一致） |
| `python study-guide-2/tools/guide.py build` | 用已核验的报告渲染页面 |
| `python study-guide-2/tools/guide.py test` | 跑隔离回归用例（错跳、歧义、CRLF、路径穿越、批次幂等与回滚预演等） |
| `python study-guide-2/tools/merge.py pages/targets/notes …` | 合并内容稿与批注计划（作者用） |
| `python study-guide-2/tools/annotate.py plan/apply/verify/rollback` | 批注计划、应用、校验、回滚的底层实现（guide.py 转调它） |

`plan` / `check-plan` / `apply` / `rollback` 是 `annotate.py` 的薄封装：定位、hash 守卫、
可逆性校验与回执格式都沿用 `annotate.py`，`guide.py` 只做路径归一（一律相对仓库根）、
参数校验，并在只读命令跑完后重新核对源码逐字节未变。

### 批注批次：预演 → 应用 → 回滚

批次目录固定为 `study-guide-2/_work/changes/<批次ID>/`，其中 `plan.json` 是唯一输入；
`apply` 成功后由工具写入 `applied.json`（前后 hash、步骤坐标、逆向记录）。

```bash
cd <仓库根>

# 1) 预演：默认只打报告，不碰源码；--out 只写报告文件
python study-guide-2/tools/guide.py plan \
  --plan study-guide-2/_work/changes/<批次ID>/plan.json \
  --out study-guide-2/_work/<批次ID>.resolved.json

# 2) 只核对：不写任何文件，通过与否看退出码（0 通过，非 0 拒绝）
python study-guide-2/tools/guide.py check-plan \
  --plan study-guide-2/_work/changes/<批次ID>/plan.json

# 3) 应用：唯一写源码入口；计划必须仍能通过预审且 hash 与当前源码一致
python study-guide-2/tools/guide.py apply --batch <批次ID>

# 4) 回滚：默认预演，确认后加 --execute
python study-guide-2/tools/guide.py rollback --batch <批次ID>
python study-guide-2/tools/guide.py rollback --batch <批次ID> --execute
```

实际行为（已用隔离副本跑过）：

- 同一批次再次 `apply` 返回 `status: ALREADY_APPLIED`、`files: []`，源码与 `applied.json` 都不变。
- 计划前置 hash 与当前源码不符时，`plan` / `check-plan` / `apply` 一律拒绝（`SHA_MISMATCH`），
  且不写入任何字节；被拒的批次不会留下 `applied.json`。
- `rollback` 不带 `--execute` 时 `dry_run: true`，源码逐字节不变；带 `--execute` 才按
  `applied.json` 的坐标逆向，恢复到批次前的字节。
- 批次 ID 必须与 `plan.json` 里的 `batch` 一致，否则 `apply` 直接报 `BAD_BATCH`，
  不会按计划里的名字另写一份回执。

注意：本套导读的源码在批次应用之后又被重写过，`_work/changes/` 下的历史批次现在跑
`check-plan` 会全部报 `SHA_MISMATCH`（退出码 1）。这是 hash 守卫在正常工作，不是工具坏点：
要再改同一处，必须按当前源码重新生成计划，不能复用旧批次。

## 本任务对源码做了什么

只在 9 个源文件里新增了整行 `[SG2:...]` 教学批注，没有改任何业务逻辑、测试、配置或协议文件。每个批次的前后 hash、操作日志与逆向记录在：

```
study-guide-2/_work/changes/<批次ID>/
```

查看本任务实际改动：

```bash
git diff --stat
git diff -- go/orchestrator python/llm-service rust/agent-core
```

### 回滚某一批教学批注

```bash
# 先预演（默认不写盘）
python study-guide-2/tools/guide.py rollback --batch <批次ID>

# 确认后执行
python study-guide-2/tools/guide.py rollback --batch <批次ID> --execute
```

回滚只撤销该批次、且仍为该批次输出的改动；如果文件在期间被改过，工具会停下并保留现场。
两者都是 `python study-guide-2/tools/annotate.py rollback --changes study-guide-2/_work/changes --batch <批次ID> [--yes]` 的等价入口。

## 离线与 Zed

- 页面在 `file:` 下工作，不加载 CDN、远程字体或网络接口。
- `zed://file/...` 链接在运行时由页面相对根路径拼出；成品里没有写死本机盘符。
- 浏览器第一次点击可能弹出「是否允许打开 Zed」，允许即可。若协议被拦截，使用按钮旁的 `路径:行号` 文本。
- 页面不会自动唤起编辑器，只有明确点击按钮才跳转。

## 安全边界

- 不启动 Shannon、Docker、数据库、Redis 或真实模型 API。
- 工具只读源码；唯一写源码的入口是 `guide.py apply`（转调 `annotate.py apply`，只写整行注释），
  以及显式加 `--execute` 的 `guide.py rollback`。
- 旧目录 `study-guide/` 原样保留，不参与本套导读的构建。

## 断点与复验

作者接手顺序与最新可信节点见 `_work/RESUME.md`；规则与禁止项见 `_work/brief.md`；逐批证据在 `_work/tasks/`、`_work/changes/`、`_work/reports/`。验收结论与未验证项见仓库根的 `VERIFICATION.md`。
