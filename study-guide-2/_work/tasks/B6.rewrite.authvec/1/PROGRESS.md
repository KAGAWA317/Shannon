# B6.rewrite.authvec / 1 — SG2 批注草稿

范围：`go/orchestrator/internal/{auth,session,vectordb,skills}/` 下
`legacy-blocks.jsonl` 中 `classification=='rewrite'` 的旧 `[CH]` 块，共 **49 条**（任务书写的「约 30 条」只数了 middleware/jwt/manager/client/search/validation/models/paths；同目录的 `skills/loader.go` 5 条与 `skills/registry.go` 7 条按「path 在上述目录下」的过滤规则一并收录）。

产出：本目录 `draft.jsonl`，一行一块，字段 `block_id / note_id / lines / source_checked / note`。

## 计数

| 目录 | 块数 | 已写 | 已回源码核 |
|---|---|---|---|
| auth/jwt.go | 3 | 3 | 3 |
| auth/middleware.go | 8 | 8 | 8 |
| session/manager.go | 6 | 6 | 6 |
| vectordb/client.go | 6 | 6 | 6 |
| vectordb/search.go | 4 | 4 | 4 |
| vectordb/validation.go | 2 | 2 | 2 |
| skills/models.go | 4 | 4 | 4 |
| skills/paths.go | 4 | 4 | 4 |
| skills/loader.go | 5 | 5 | 5 |
| skills/registry.go | 7 | 7 | 7 |
| **合计** | **49** | **49** | **49** |

## 已核过的数值断言

- session：`maxHistory` 默认 500、`ttl` 默认 720h、`cacheSize` 默认 10000（超限删 `maxSessions/2`）、`saveSession` 的 `ttl<=0` 回落 `m.ttl`。
- vectordb：`Port` 6333、`TopK` 5、`Timeout` 5s、`poolMultiplier` 默认 3 且上限 100；阈值 0.75（config 默认与工作流策略侧）/0.7（supervisor_memory）/0.95（record_query 查重）。
- skills：`Skill` 11 个 frontmatter 字段、默认 `version=1.0.0`、`scanner.Buffer(64KB, 2MB)`、`SkillsPathEnvVar` 全仓零引用。
- auth：`RequireScopes` 全仓零调用；scope 常量 9 个；`GetUserContext` 18 处调用。

## 与 facts 不一致、已在 `note` 里标出的三处

1. `lb-64f1c3bb2f`：facts 说「没有吊销表」，实际 `refresh_tokens` 有 `revoked/revoked_at`（`auth/service.go` 轮换时置真），缺的只是 access token 侧的 jti 吊销。
2. `lb-a55f40adfe`：facts 说解出的 `UserContext`「没有任何来源标记」，实际有 `TokenType`（`"jwt"`/`"api_key"`）与 `IsAPIKey` 两个字段，只是读它的地方只有网关的限流与 API key 管理。
3. `lb-2cf84efd63`：facts 写「另外八个 scope 常量」，常量总数是 9，表述改为「除 skills:dangerous 外的八个」。

## 未解决

- 源码里有多处字面量已被替换成 `***`（`auth/jwt.go:169` 的 `IsAPIKey:  ***`、`auth/middleware.go:77` 的 `apiKey :*** r.Header.Get(...)`、`auth/service.go:500`、`gateway/internal/middleware/auth.go:87`）。这不影响批注正文，但该目录当前无法编译，任何「跑测试取证」的路径都会先撞上它。
- `skills/loader.go` 与 `skills/registry.go` 不在任务书列的 8 个文件里，但落在「上述目录下」的过滤规则内；如果上游另有代理负责这两个文件，需要按 `block_id` 去重（本批未与任何兄弟 draft 撞 `note_id`）。
