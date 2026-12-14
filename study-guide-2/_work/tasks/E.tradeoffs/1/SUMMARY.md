# 模块 10 · 设计与权衡（E.tradeoffs / 尝试 1）

15 条，正文在 `items.jsonl`（T-001…T-015）。每条按「具体问题 → 代码怎么解决 → 什么条件下有用 → 多付了什么成本 → 改这里还得核对哪些地方」写。

读法：`judgment = fact` 表示结论能从代码直接读出（含代码注释自己写明的）；`judgment = inference` 表示要把几处代码拼起来、或者依赖运行期条件才能得出，本文里用〔推断〕标出。个人判断不写进「作者动机」，代码注释里写了的理由才写成理由。

---

## 一、值得保留的设计（5 条）

**1. T-002 · 选路与执行分层，计划当输入传下去**
router 只按顺序过闸门，命中哪个分支就把整单交给对应的子 workflow，自己等结果（E-wf.032）；分解出来的计划作为子 workflow 的输入字段传下去，所以 DAG 里「没有预计划就自己分解」那一支在正常链路永远不跑（E-wf.018）。挡住的是「同一份任务被分解两次、两次结果还不一样」。代价是判断逻辑在两层各写一份，router 与 DAG 的 isSimple 对零子任务给出不同答案（E-wf.056）。改阈值或分支顺序时，两处必须一起看。

**2. T-005 · 已经知道调哪个工具时，不让模型再选一次**
Rust 的入口按顺序判断，context 里有 tool_calls 就按列表执行，有 tool_parameters 就执行指定工具，两支都不问模型（E-rs.009、E-rs.011）。挡住的是「模型看见了工具但选择不用」这类确定性场景下的空转。代价在别处：三个入口的白名单语义不一致，空列表在 Rust 是「全放行」（E-rs.033），在 Python 的 forced 分支是「全部跳过」（E-py.111）。改「空列表代表什么」要三处一起改。

**3. T-007 · 事件与持久化都放在旁路，失败不改成败**
事件出口无论发布结果如何都返回 nil（E-act.059），持久化入队失败也只记日志（E-act.065）。挡住的是「模型已经答完，却因为 Redis 抖一下把任务判失败」。代价是反过来没有信号：任务成功但库里没记录、事件少了几帧，调用方都看不到；历史事件读 Postgres、实时流读 Redis，两条通道保留期不同，排障要同时看（E-gw.057、E-act.060）。

**4. T-010 · 跨语言只承认自己实现得了的字段**
Rust 只读 AgentConfig 的两个字段，其余传了没人读（E-rs.007）；工具列表被压成一个布尔，空列表与未指定从此不可区分（E-rs.012）。挡住的是「传了一个没人实现的参数，却以为它生效了」。代价是传了不等于生效、而且没有回执；反向也有信息损失：Rust 把 latency_ms 写死 100，Go 看到它大于 0 就覆盖本地真实计时（E-rs.062）。改 proto 字段要同时核对 Go、Rust、Python 三处读取点。

**5. T-014 · 用 GetVersion 让老执行按原路重放**
暂停/取消的初始化第一行先取版本号，老执行直接 return，连信号通道都不注册（E-wf.076）；还有一处只剩「取出版本号后丢弃」的残留，留着是为了让老 history 重放时消耗同一条记录（E-wf.010）。挡住的是「改了 workflow 代码，昨天启动的长任务重放时分叉」。代价是版本号永久留在代码里，不能删也不能改顺序；被挡住的老执行永久没有暂停能力。

---

## 二、现实妥协（5 条）

**1. T-001 · 提交即返回，收尾交给一个进程内协程**
网关同步等一次 gRPC，拿到的只是任务标识（E-gw.029）；orchestrator 写一条 RUNNING 初始行后起 `watchAndPersist` 等终态（E-orch.052、E-orch.053）。5 分钟是 `Get` 的超时而不是 sleep（E-orch.066）。有用的条件是「执行以分钟计、客户端愿意自己查」。代价：这个协程不进 Temporal、没有持久化，启动点只有提交这一处，进程重启后停在 RUNNING 的行没人补；此时走数据库回退会把 RUNNING 报成 UNSPECIFIED（E-orch.076），两个视图对不上〔推断〕。

**2. T-003 · 重试单位是整个 activity，副作用跟着重来**
`executeAgentCore` 没注册，所以不单独重试，重试粒度始终是外层 activity（E-act.013）；simple 路径的上限是 2 次、单次 2 分钟（E-act.012）。有用的条件是「下游错误是暂态的」。代价是重试会把已经发生的模型调用与工具执行再跑一遍；写库只有一半做了保护——agent execution 用 SideEffect 预生成 ID 写同一行（E-wf.042），tool execution 每次新 UUID（E-act.066）。确定性失败被刻意做成 error=nil 来避开重试（E-act.014），代价是失败只剩一句话、没有错误码。

**3. T-004 · 有工具就没有 token 级流式**
只要这一轮涉及工具，`useStreaming` 就被置假（E-act.022），原因是流式响应拿不到带工具成本明细的 metadata（E-act.028、E-rs.061）。有用的条件是「纯对话，想压首字延迟」。代价：有工具的任务在 SSE 里看到的是事件不是 token；这个判断是 activity 内的局部值，事后无法从数据上判断这次为什么没流式。流式那条路本身也更薄：Rust 侧没有 enforcer（E-rs.024），用量塞在一个伪 ToolResult 里（E-rs.026）。

**4. T-006 · 预算账本与成本流水是两套数**
预检只读进程内账本（E-act.036、E-act.040），成本另走 token_usage 流水，simple 路径的 cost_usd 还是固定单价的粗估（E-wf.051）。有用的条件是「要在调用模型之前就拒掉明显超额的请求」。代价：账本不持久、不跨副本；优先级队列模式下每个 worker 各拿一份 activity 实例，于是进程里有四份账本，任务被哪个队列消费就只在那一份上累加（E-orch.083）〔推断〕；超预算时记账被截断成上限而不是实际消耗（E-act.046）。

**5. T-015 · 成败只认 error，Success 字段不参与判定**
多数路径把业务失败做成 error=nil 加 Success=false（E-act.014），workflow 只判 err != nil，于是 simple、DAG、research 几条主路径末尾都无条件返回成功（E-wf.050、E-wf.071、E-wf.102）。有用的条件是「不想让确定性失败被 Temporal 反复重试，同时让父层继续合成部分结果」。代价是 agent 侧失败到上层眼里仍是成功，`ExecuteSimpleTask` 甚至把 Success 写死 true、不往下传（E-act.010），上层只能从「答案是不是空的」反推。

---

## 三、改动影响面（5 条）

**1. T-009 · 注册名由函数名生成**
没有显式名字时取函数完整名字的最后一段（E-orch.084），调用侧传同一个函数值，两边才对得上。这里改动最容易被低估：改成字符串别名注册、或给被注册的函数改名，匹配就断在这一行，而注册函数恒定返回 nil、没有任何校验（E-orch.082），错误只在运行期以「类型未注册」出现。加队列还要注意注册按 worker 重复执行，带状态的 activity 每次新建一份（E-orch.022、E-orch.083）。

**2. T-011 · 路由优先级与角色预设**
agent 压过 role（E-wf.013），role 自造计划复杂度固定 0.5、默认阈值 0.3 下落到 DAG（E-wf.014），mode 走 labels 且 workflow 优先于 mode（E-orch.043）。工具侧 None 与 [] 是两件事：None 回落角色整套白名单，[] 才是明确不给（E-py.022）。改优先级要连带看 router 的两处 agent 判定、DAG 自己的再判简、三个调用点传的 suggested_tools；改预设白名单要连带看 preset∩registry 的两次静默收窄（E-py.023、E-py.024）与危险工具的另一套过滤（E-py.113）。

**3. T-012 · 模板、Swarm、Research 是三套执行器**
Template 串行跑计划、答案是最后一个节点的输出（E-wf.085、E-wf.086）；Swarm 由 Go 侧三道闸门踩刹车、自己判定结束并跳到收尾（E-wf.105、E-wf.107）；Research 用覆盖评估决定要不要继续补查（E-wf.098）。改任一条都要连带看它的终止判据与收尾补偿（Swarm 收尾会把任务板补成 completed，E-wf.108），以及父侧对 result.Success 的使用。三条路径末尾都无条件返回成功（E-wf.071、E-wf.102、E-wf.109）。

**4. T-008 · 上下文合并顺序与 10 条记忆上限**
合并时 Context 先、SessionCtx 后，同名键被会话上下文覆盖（E-act.006）；记忆三路合并后硬截断到 10 条，顺序 recent、semantic、summary（E-act.056）。改顺序要连带看审计里记的是谁、记忆挂载归属（走 TaskMetadata.UserId）与各 workflow 写 agent_memory 的位置；改上限要连带看三路 topK 与去重键。取记忆的错误被丢弃（E-act.053），「没有记忆」与「取失败」在 downstream 无法区分，这一点在改召回逻辑时最容易漏。

**5. T-013 · 网关中间件逐条手写，幂等只在最后做事后回放**
没有全局中间件链，每条路由自己包（E-gw.001）；提交五层、读路径三层（E-gw.002、E-gw.004）。幂等在最内层，只缓存 2xx，命中回放原状态码与头（E-gw.017）。改顺序要连带看各路由的错误形态、被拒请求是否也计了限流、SSE 的 token 取法（E-gw.039）。新增路由没有可继承的默认层数，必须逐条决定；幂等在并发同键请求上不拦，只在响应完成后回放（E-gw.017）〔推断：回放发生在响应写入之后〕。

---

## 四、登记但未改的两处

1. **源码里有一条旧教学批注与代码不符。** `go/orchestrator/internal/workflows/orchestrator_router.go` 约 1141 行（`[CH10][★核心]` 块第 3 点）写「带 role 的单步任务因此稳定走 simple」，但同一函数的 `isSimple := decomp.ComplexityScore < simpleThreshold && simpleByShape` 拿 0.5 与默认 0.3 比较，结果为假，实际走 DAG 的 default 分支（与 E-wf.014 一致）。本次只读源码、未改批注，登记给主代理判定。
2. **无法离线证实的部分。** Rust 无工具链，流式取消（三处 `let _ =` 丢弃发送结果）只能读到「没有显式 abort 分支」，不能证明 tokio 任务何时结束；`watchAndPersist` 进程重启后的实际可观测行为、以及四份预算账本在真实负载下的偏差，都需要运行验证，本次禁止启动服务。

---

## 五、复验方法

```bash
cd /d/F/ZedProjects/Shannon
python - <<'PY'
import json, glob
ids=set()
for f in glob.glob("study-guide-2/_work/tasks/C.*/1/findings.jsonl"):
    for l in open(f, encoding="utf-8"):
        if l.strip(): ids.add(json.loads(l)["id"])
rows=[json.loads(l) for l in open("study-guide-2/_work/tasks/E.tradeoffs/1/items.jsonl", encoding="utf-8")]
print("items", len(rows), "missing", [ (r["id"], e) for r in rows for e in r["evidence"] if e not in ids ])
PY
# role 与 simple 的冲突点
sed -n '1130,1145p' go/orchestrator/internal/workflows/orchestrator_router.go
# 幂等只缓存 2xx、无锁
sed -n '100,150p' go/orchestrator/cmd/gateway/internal/middleware/idempotency.go
```
