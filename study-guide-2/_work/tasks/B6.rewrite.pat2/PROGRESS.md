# B6.rewrite.pat2 — patterns 旧块改写为 SG2

范围：`go/orchestrator/internal/workflows/patterns/` 下 3 个文件，清单 `classification=='rewrite'` 共 32 块（browser 13 / reflection 10 / chain_of_thought 9）。
只读源码，未改源码、未改 content、未做 git 写、未启服务。

产出：`1/draft.jsonl` — 32 行，字段 block_id / note_id / lines / source_checked / note。

## 进度

| 文件 | 清单块数 | 已写 | 状态 |
|---|---|---|---|
| browser.go | 13 | 13 | 完成 |
| reflection.go | 10 | 10 | 完成 |
| chain_of_thought.go | 9 | 9 | 完成 |
| 合计 | 32 | 32 | 完成 |

## 自检（脚本校验，非人工目测）

- block_id 集合与 `blocks.json` 完全一致：缺 0 / 多 0 / 重复 0。
- note_id 全仓唯一：本批 32 条互不重复，且与全仓现有 129 条 `SG2:go6.*` 无撞名（`go6.browser.*` / `go6.reflect.*` / `go6.cot.*` 三个前缀此前未被占用）。
- 首行正文（去掉 ID 后）无重复 → 无「同一决定写两条」的机械改写对。
- 每块 2–3 行，最长行 152 字符（限 230）。
- 续行不含 `[SG2:`；全文不含「下一站 / 第 N 步 / 源文件:行号 / HTML」。
- source_checked 全为 true（逐块读源码 + grep 关键数值）。

## 写法约定

- 首行 `// [SG2:go6.<短名>]`，首句 = 做了什么 + 忽略会误判什么。
- 续行只写条件、字段变形、静默后果、失败分支。
- 不写「下一站 / 第几步 / 旧行号 / HTML 路径」；续行不带 `[SG2:`。
- note_id 前缀按文件分：`go6.browser.*` / `go6.reflect.*` / `go6.cot.*`，已与全仓 129 条现有 SG2 ID 比对无撞名。
- 续行不带 `// ` 前缀（与已落盘的 `B6.rewrite.dmn` 草稿一致，由下游统一加前缀）。

## 与旧块的事实分歧（已改正，逐条有取证）

1. `browser.go` 完成判据：旧块写「有没有出现『已完成』之类的短语」，实际是六个英文字面量（task complete / task completed / successfully completed / all steps completed / i have completed / have been completed），中文「已完成」一个都不命中 → `go6.browser.complete-by-phrase`。
2. `browser.go` 截图清洗：旧块说剔掉「内联的图片数据」，实际只匹配 `"screenshot": "` 与 `"screenshot":"` 两个字面量、值长于 500 字符才替换，短值直接 break 掉同 pattern 的后续处理（react.go:921-950）→ `go6.browser.strip-screenshot`。
3. `chain_of_thought.go` 答案兜底：旧块说「取最后一段」的兜底永远走不到，实际 `if len(paragraphs) > 0` 恒为真、steps 为空时必然走它；真正走不到的是末句 `return response` → `go6.cot.answer-markers`。
4. `chain_of_thought.go` MaxSteps：旧块「配成 3 不会少解析、配成 50 也不会多解析」表述含混，实际它只作 make 容量、完全不限制步数 → `go6.cot.max-steps-capacity`。
5. `chain_of_thought.go` Mode=reasoning：旧块断言「agent-core 只认 simple 与 complex」，属跨语言未取证结论，已删；改为「Go 侧不校验该值是否被下游识别」→ `go6.cot.mode-reasoning-string`。
6. `reflection.go` 跳过块（151-154）与 `chain_of_thought.go` 跳过块（204-207）都不是纯旁支：前者决定事件流与账单归属，后者含一条会覆盖结果的澄清重问分支，均按 rewrite 写成正文批注。

## 逐块记录

### browser.go（13/13）

- lb-f618f2b1f9 → go6.browser.loop-scheduler：文件级导读，改成「调度器不执行动作」+ 四个状态变量 + 20/5 双层裁剪。
- lb-4f08d6c81e → go6.browser.one-call-per-turn：补 GetVersion 版本分支语义（新跑 V2、旧历史 V1）。
- lb-4cd34d731d → go6.browser.slow-action-timeout：3 分钟 + MaximumAttempts=2（:95-104）。
- lb-c6bd5227d6 → go6.browser.iter-bound：策略侧传 15（browser_use.go:113）；暂停固定串在 :153。
- lb-0eade197ba → go6.browser.obs-window-5：len>5 切尾（:198-206）。
- lb-f1e5d608d8 → go6.browser.obs-as-field：agentContext["observations"]（:214）。
- lb-233301ee42 → go6.browser.suggested-tools：字段是 SuggestedTools，不是白名单（:254/273）。
- lb-e2cb7a627d → go6.browser.error-as-observation：错误入 observations、不入 actions（:285-287）。
- lb-ba08f49b01 → go6.browser.strip-screenshot：只两个 screenshot 字面量、阈值 500、短值 break（react.go:921-950）。
- lb-1c1eff8901 → go6.browser.history-caps：20 条上限（:331-336）。
- lb-33e21fae36 → go6.browser.stuck-brake：iteration>2 && !hasRecentToolExecutions(2)（:373）。
- lb-1733fe4396 → go6.browser.observation-table：switch 分支与空输入返回空串（:522-559）。
- lb-1fc818bd70 → go6.browser.complete-by-phrase：六个英文短语，中文不命中（:575-582）——旧块说「已完成之类的短语」，已改正。

### reflection.go（10/10）

- lb-2db0188999 → go6.reflect.narrow-rewrite：三条退出都返回 nil error；局部变量不外泄。
- lb-699a702148 → go6.reflect.disabled-half-score：Enabled=false 返回 0.5；六个调用点全写死 true。
- lb-13c72333c6 → go6.reflect.retry-counts-evals：MaxRetries 数评估轮次，最多重写 MaxRetries-1 次；react/wrappers 传 1。
- lb-23e8e789fd → go6.reflect.eval-error-swallowed：错误被吃掉，只留一行 Warn；MaximumAttempts=1。
- lb-4b9f6f6fbb → go6.reflect.threshold-gate：唯一质量门，第二返回值三处来源不同。
- lb-e659adfc5d → go6.reflect.feedback-keys：三个 context 键；improvement_needed 只写不读。
- lb-ba7cc93b10 → go6.reflect.parent-id-forward：parentID 同时决定事件流归属与 TaskID。
- lb-5a459f235f → go6.reflect.rewrite-activity：SynthesizeResultsLLM、2 分钟、2 次、allowed_tools 置空。
- lb-5bafa6b960 → go6.reflect.rewrite-lands：FinalResult 赋值 + TokensUsed 累加，与下面记账口径不同。
- lb-90e7b051b2 → go6.reflect.unbudgeted-tokens：绕开预算活动，AgentID 硬编码 reflection-synth。

### chain_of_thought.go（9/9）

- lb-872534b55d → go6.cot.prompt-parsed-steps：一次调用产出两样东西；四个纯函数定行为；超时 5 分钟、重试 3 次。
- lb-19e35606e2 → go6.cot.max-steps-capacity：MaxSteps 只作 make 容量，默认 5。
- lb-80f51aa970 → go6.cot.mode-reasoning-string：Mode=reasoning 无对应推理参数。
- lb-a5124c753d → go6.cot.clarify-branch：置信度 <0.7 且 RequireExplanation 才重问；一半预算；失败静默。
- lb-800f21ef11 → go6.cot.result-shape：五字段返回；ShowIntermediateSteps 改写 FinalAnswer。
- lb-1fcae66543 → go6.cot.prompt-vs-parser：模板与解析器两套约定；自定义模板只换 {query}。
- lb-d765f0d84a → go6.cot.step-prefixes：六个前缀白名单，只到 3.；退化路径 20 字节 / 5 段。
- lb-979fee00aa → go6.cot.answer-markers：五个标记按序找、必须带冒号；末句 return 是死代码。
- lb-e7f29e8e9d → go6.cot.confidence-heuristic：0.5 起、四加项、子串计数误伤、0.7 分界。

## 未做（不在本任务范围）

- 未插入源码、未跑 annotate/merge/apply、未改 notes.json 与 content。
- 未删除旧 `[CH..]` 块（本任务只交草稿）。
