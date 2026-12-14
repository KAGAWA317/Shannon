# SUMMARY — G.gateway.density / 尝试 1

产物：`notes.fragment.json`（8 条）、`targets.fragment.json`（8 条）、本文件、`PROGRESS.md`。
范围：只读 `D:/F/ZedProjects/Shannon`，未改源码、未动页面、未做 Git 写、未启服务。

## 0. 取舍

按「一个真实决策或状态变化」为单位筛，不按文件配额补条。9 个文件里只写到 8 条，`handlers/skills.go` 一条没写：三个 handler 都是只读投影，除已被旧注释覆盖的「返回 source_path / 全文」外，找不到删句检查能过的决策；旧注释（CH05）已在讲同一件事，再写就是重复。

每条都通过三道自检：条件能从代码读出来、后果能落到具体值或具体状态、忽略它会让人做出错误判断。8 条都**没有**页面步骤覆盖 —— 页面（03-gateway s1–s6）只走 `POST /api/v1/tasks`、`GET /api/v1/tasks/{id}`、两个流式入口和五层中间件概览；02-streaming s1 只讲代理角色、改路径、摘凭证、FlushInterval。下面第 3 节列建议新增步骤。

## 1. 条数

| 文件 | 条数 | note_id |
|---|---|---|
| middleware/ratelimit.go | 1 | gw2.ratelimit-utc-day |
| middleware/auth.go | 1 | gw2.auth-token-prefix |
| handlers/tools.go | 1 | gw2.tool-raw-forward |
| handlers/memory.go | 1 | gw2.memory-default-dir |
| handlers/session.go | 1 | gw2.sessions-total-fallback |
| handlers/task.go | 1 | gw2.list-limit-fallback |
| openai/session.go | 1 | gw2.openai-session-error-swallow |
| proxy/streaming.go | 1 | gw2.proxy-no-errorhandler |
| handlers/skills.go | 0 | — |

## 2. 逐条一句话

- `gw2.ratelimit-utc-day`：`now.Truncate(24h)` 把日窗口切在 UTC 零点，UTC+8 部署时额度在当地 8 点重置；切分点进了 key，改语义会整体换桶。
- `gw2.auth-token-prefix`：日志前缀取 8 个字符，归一化后的 `sk_` key 有 5 个密钥字符进日志，`***` 兜底对真实 key 不生效。
- `gw2.tool-raw-forward`：上游回包解不成 JSON 就原样透传并 return，跳过记账，这次调用不计费且 body 与 Content-Type 不一致。
- `gw2.memory-default-dir`：`SHANNON_USER_MEMORY_DIR` 缺失时落到 `/tmp/shannon-users`，重启即丢、多副本各看各的，响应里无任何提示。
- `gw2.sessions-total-fallback`：COUNT 失败时把当页条数当 total 返回，分页提前结束且只留一条 Warn。
- `gw2.list-limit-fallback`：`limit` 越界丢回默认 20 而不是截到 100，少拿八成且无提示。
- `gw2.openai-session-error-swallow`：会话解析错误被上层吞掉、退回内容派生会话，Redis 故障表现为「每轮失忆」而不是 5xx。
- `gw2.proxy-no-errorhandler`：未设 ErrorHandler，上游故障走标准库 log + 502，SSE 客户端收不到 ERROR_OCCURRED 帧。

## 3. 建议新增步骤（这些决策目前没有任何页面步骤）

1. **03-gateway，s1 之后**：加一步「日窗口的边界在哪」——读者按本地日理解配额会算错重置时间；对应 `gw2.ratelimit-utc-day`。
2. **03-gateway，auth 行之后**：加一步「失败日志里留下什么」——`gw2.auth-token-prefix`，页面现在只写了 401 的 body。
3. **03-gateway，新增一节「工具直连端点」**：`POST /api/v1/tools/{name}/execute` 的代理与记账条件；`gw2.tool-raw-forward` 需要这一步才落得下。
4. **03-gateway 或新页，新增「非任务类端点」一节**：磁盘记忆 `GET /api/v1/memory/files`、会话列表 `GET /api/v1/sessions`；承载 `gw2.memory-default-dir`、`gw2.sessions-total-fallback`、`gw2.list-limit-fallback`（三个端点共用同一套「越界/失败静默回落」的模式，可合成一步）。
5. **03-gateway 末尾或独立页，新增「OpenAI 兼容层的会话映射」**：`X-Session-ID` → Redis → `shannon-<uid>-<sid>`，以及失败时的降级；对应 `gw2.openai-session-error-swallow`。
6. **02-streaming，s1 之后**：加一句「代理自己出错时发生什么」——`gw2.proxy-no-errorhandler`；s1 现在只讲正常路径。

## 4. 未解决

- `handlers/skills.go` 未产出条目（理由见第 0 节），需要另一次判定：是补一条「版本列表空即 404，与技能不存在不可区分」，还是把该文件从本层密度任务里移除。
- `gw2.proxy-no-errorhandler` 依赖 `httputil.ReverseProxy` 的默认 `ErrorHandler` 行为（标准库实现），本仓未覆盖该函数，属「按标准库默认行为推断」，未运行验证。
