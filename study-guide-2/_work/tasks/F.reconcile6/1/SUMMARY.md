# F.reconcile6 — 47 个 rewrite 的逐条判定

任务 ID：F.reconcile6 / F　尝试：1　角色：F 批注计划（只判定与给建议，不写源码）

产物：`study-guide-2/_work/tasks/F.reconcile6/1/reconciliation.jsonl`（47 行）、本文件、`PROGRESS.md`。

## 输入与口径

- HEAD `cf77a039`；快照 `_work/reports/R6/input.json`；五个目标文件 SHA-256 与快照逐一致（见 PROGRESS.md 表）。
- 判定对象只有 `F.legacy.plan/1/blocks.jsonl` 的 47 个 `rewrite`；67 个 `delete` 不重评、不重新删块。
- 47 条与计划一一对应：`note_id`、`file`、`line_start/line_end` 全部核对无缺无重（脚本比对通过）。
- `resolved_by` = 现有真实 SG2 批注已覆盖同一决策；`dropped` = 断言与落点不符 / 页面已同等具体度覆盖 / 旧块仍在 / 并入相邻批注；`gap` = 以上都不成立且符合 §7.1。

## 总数

| 文件 | 条数 | gap | dropped | resolved_by |
|---|---|---|---|---|
| `task.go` | 13 | 6 | 6 | 1 |
| `main.go` | 2 | 1 | 1 | 0 |
| `registry.go` | 2 | 1 | 1 | 0 |
| `service.go` | 14 | 6 | 3 | 5 |
| `orchestrator_router.go` | 16 | 7 | 8 | 1 |
| **合计** | **47** | **21** | **19** | **7** |

## gap：21 条缺失决策（就地批注建议）

插入行是当前文件的行号，只作参考；落点以 `anchor_before` 原文唯一匹配为准（21 条已用脚本验证唯一、`anchor_after` 紧跟）。`缩进` 是建议的 tab 数。完整草稿（两到三行白话 + 前后锚点原文）在 `reconciliation.jsonl` 的 `proposal` 字段。

| seq | 文件:插入行 | 缩进 | 建议 note_id | 决策（一句话） |
|---|---|---|---|---|
| 1 | `task.go:229` | 2 | `gw.skill-two-keys` | 技能名一次查表后，三道判定（查不到 400 / 停用 400 / 危险 403）同步完成，顺序固定。 |
| 4 | `task.go:307` | 1 | `ctx.model-tier-top-wins` | 顶层 model_tier 无条件覆盖 context 同名键；preset 只在缺失时补默认；只认 small/medium/large。 |
| 5 | `task.go:604` | 2 | `gw.session-id-local` | 没带会话 ID 时用 uuid 现生成；它进 Metadata.SessionId、X-Session-ID 与会话键，不是 Temporal 的 workflow ID。 |
| 11 | `task.go:1628` | 1 | `gw.attachments-redis-ttl` | 附件落 Redis 单键 shannon:att:<12 位 id>，TTL 30 分钟，Redis 是唯一副本；过期后历史里的引用还在。 |
| 12 | `task.go:1679` | 2 | `gw.attachments-decode-limits` | 内联附件解码后总量 25 MB、请求体 40 MB、文件名只留最后一段；类型必须在可提取白名单里。 |
| 13 | `task.go:1641` | 2 | `gw.attachments-two-admissions` | 内联上传要求类型在可提取白名单里；URL 引用只拒绝危险类型，同一份压缩包换条路就能过。 |
| 14 | `main.go:139` | 1 | `gw.skills-load-lifecycle` | 技能只在进程启动时同步加载一次，Finalize 后只读；没有监听、没有 reload，多副本生效时间不同。 |
| 17 | `registry.go:75` | 1 | `registry.no-wrapper` | 注册必须是原始函数：外面再包一层，类型名就变了，历史里已启动的调用重放时找不到类型。 |
| 20 | `service.go:422` | 1 | `submit.identity-sources` | 身份先看 auth ctx；只有默认 dev 用户（末尾 0002）才改用请求 metadata 的 userId；取不到 ctx 才整体回落到 metadata 的 userId/tenantId。 |
| 22 | `service.go:488` | 2 | `session.ownership-check` | 取回的会话不属于当前用户时置空、走新建，并且不返回错误，避免用错误码探测会话是否存在。 |
| 23 | `service.go:549` | 3 | `session.create-with-request-id` | 新会话直接用请求带的 ID 创建；首轮 role 与整个 task context 存进会话，后续改这些键不会回写。 |
| 25 | `service.go:927` | 1 | `submit.memo-tenant` | 租户复制进 Temporal memo，一份在输入里给执行用，一份在 memo 里给读接口做归属判断；memo 只在启动写一次，无对账。 |
| 30 | `service.go:3005` | 1 | `status.db-tenant-gate` | 数据库这道判断看 tenant_id 列非空：非空就比较，为空就放行；只保护新写入且写成功的行。 |
| 31 | `service.go:3375` | 1 | `usage.missing-tenant-skip` | memo 里没有租户时记一条警告就返回成功，这次消耗不计入任何租户；RecordUsage 本身是空函数。 |
| 32 | `orchestrator_router.go:226` | 3 | `router.template-fallback` | 模板命中时不做模型规划直接起 TemplateWorkflow；它排在分解之前，也是唯一能撤回自己的路由（失败且允许回落时置假继续）。 |
| 35 | `orchestrator_router.go:433` | 3 | `research.review-gate` | 人工确认只有两条出路：带 workflow ID 的批准信号，或计时器到点；两者互斥，超时先发错误事件与完成事件再返回。 |
| 37 | `orchestrator_router.go:776` | 3 | `router.decompose-fallback` | 分解失败造一个复杂度 0.1、单子任务的计划继续跑；结果无失败标记，最终状态仍是成功。 |
| 40 | `orchestrator_router.go:987` | 1 | `router.parent-stream-id` | 子 workflow 的事件挂父 ID：这个字段必须在任何分派之前写好，否则事件落进没人订阅的键。 |
| 41 | `orchestrator_router.go:990` | 1 | `router.agent-by-name` | context.agent 命中即交 AgentWorkflow，跳过后面的策略判定；载荷要从 TaskInput 转成 agent 输入，漏字段静默丢上下文。 |
| 42 | `orchestrator_router.go:1579` | 1 | `router.browser-whitelist` | 自动识别只看一张两个域名的白名单（微信文章）；其余地址交给分解去挑抓取工具，新站点要手动加表。 |
| 46 | `orchestrator_router.go:1298` | 1 | `router.history-remap` | 两个包各有一份 Message，这里逐条只搬 role/content/timestamp，消息级 metadata 全丢；漏字段无编译错误。 |

### 草稿样例（seq 4，完整字段见 JSONL）

```text
// [SG2:ctx.model-tier-top-wins] 请求顶层的 model_tier 到这里无条件覆盖 context 里的同名键；预设阶段只在缺失时补一个默认值。
// 所以同一请求里 preset 说 small、顶层说 large，最后生效的是 large；只认三档，其它值直接 400。
```

## resolved_by：7 条已由真实 SG2 批注承接

| seq | 计划 note_id | 承接 ID | 落点 |
|---|---|---|---|
| 9 | `gw.stream-submit-url` | `gw.stream-submit-201` | `task.go:810` |
| 18 | `submit.payload-preflight` | `orch2.svc-payload-trim` | `service.go:138` |
| 19 | `submit.start-error-mapping` | `orch2.svc-start-error-codes` | `service.go:186` |
| 24 | `submit.payload-trim` | `orch2.svc-payload-trim` | `service.go:138` |
| 26 | `submit.workflow-id-format` | `submit.workflow-id-expr` | `service.go:666` |
| 29 | `watchdog.wait-and-persist` | `svc.watch-persist` | `service.go:1164` |
| 43 | `router.browser-force-tool` | `py2.function-call-any` | `python/llm-service/llm_service/api/agent.py:2172` |

## dropped：19 条及理由分类

| 类别 | seq | 依据 |
|---|---|---|
| 断言与落点不符 | 10 | 旧块压在 `GetTaskEvents`，该函数直连 Postgres `event_logs`；Redis 流读在 admin server 的 `handleSSE`，已由 `stream.proxy-role` 与 11 页第 20 章行覆盖 |
| 旧块仍在，决策未丢 | 2、3 | `agent.py:1332` 仍讲 system_prompt 顶掉 role preset；`skills/models.go:26-31` 仍讲 RequiresTools/BudgetMax 只声明不生效 |
| 并入相邻批注 | 15 | 与 seq 14 同一条启动路径，合并进 `gw.skills-load-lifecycle`，避免 16 行内两条批注 |
| 页面已同等具体度覆盖 | 6、7、8、16、21、27、28、33、34、36、38、39、44、45、47 | 见各条 `evidence` 的页面引文：03 页提交/错误映射、04 页启动与落库、05 页 17 道闸门、10 页注册名、11 页第 16/23/26 章行 |

## 未决与限定

- 21 条 gap 的 `note_id` 是建议值；落盘前仍需主代理按 §7.1 做全仓唯一性与语义 ID 复查（本轮已确认都不与现有 129 个 SG2 ID 冲突）。
- `dropped` 里「页面已覆盖」是按页面正文/表格的具体度判断的，不是逐句等价；若主代理要把其中某条提升为双跳转步骤，应按对应 seq 的 `decision` 重新立 gap。
- seq 1 的批注草稿只讲三道判定的顺序；「name / name@version 双键」仍由 `skills/registry.go:75-77` 旧块承接，未重复。
- seq 14 的批注草稿合并了 seq 15（LoadDirectory 只 Warn / Finalize Fatal），两者相距 8 行，故只设一个点。
- 页面引文来自 `content/pages/*.json` 当前版本；本轮没有重新渲染 HTML，页面与 JSON 的一致性由主代理的渲染/校验环节负责。
- 没有改动源码、页面、共享清单；没有启动服务、安装、联网；Git 只读。

## 复验方法

```bash
cd /d/F/ZedProjects/Shannon
# 1) 47 条与计划一一对应、无缺无重
python -c "import json;r=[json.loads(l) for l in open('study-guide-2/_work/tasks/F.reconcile6/1/reconciliation.jsonl',encoding='utf-8')];p=[json.loads(l) for l in open('study-guide-2/_work/tasks/F.legacy.plan/1/blocks.jsonl',encoding='utf-8')];rw=[x for x in p if x['action']=='rewrite'];print(len(r),len(rw),set(x['block']['note_id'] for x in r)^set(x['note_id'] for x in rw))"
# 2) 每个 gap 的 anchor_before 在目标文件唯一，anchor_after 紧跟其后
# 3) 每条 evidence.quote 是对应文件/页面的原文子串
```

## 回执

- 任务 ID：F.reconcile6 / F；产物：`reconciliation.jsonl`（47 行）+ `SUMMARY.md` + `PROGRESS.md`。
- 结论：7 条 resolved_by、19 条 dropped、21 条 gap；47/47 已核，无缺无重。
- 未决：gap 的 note_id 与落点待主代理落盘前复查；页面覆盖类 dropped 属判断项，可按需提升。