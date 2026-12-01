/*
[CH11][导读] 这是整章最容易被误读的文件：打分器完全不调 LLM，40 行纯本地字符串判断（不含批注），注释里写明「刻意不做外部调用，以保证 workflow 确定性和 CI 可离线运行」。
 1. 角色：reflection 的质量裁判。它决定「这一版答案够不够好」，也就决定了反思循环会转几圈。
 2. 必看：两条 return 分支的分数（0.3 与 0.85）、criteria 如何被塞进 feedback 文本、以及为什么这两个数字直接决定了重写永不发生。
 3. 可跳过：无——整个文件只有 40 行，两条分支都要看。
 4. 上下游：上游 patterns/reflection.go 的 ExecuteActivity("EvaluateResult") → 本文件 → 下游只返回一个浮点数与一段模板化英文。
*/
package activities

import (
	"context"
	"strings"
)

// EvaluateResult provides a minimal, fast heuristic to score a response.
// It avoids external calls to keep workflows deterministic and CI friendly.
// EvaluateResult 用最小、快速的启发式给 response 打分；
// 刻意不做外部调用，以保证 workflow 确定性和 CI 可离线运行。
/*
[CH11][★核心] 打分只有两档：内容去空白后长度小于 8 就给 0.3，否则给 0.85。中间没有任何渐变，也没有任何语义判断。
 1. 机制：先 strings.TrimSpace，再判空与长度；命中短文本分支时 feedback 是「太短了，补细节」，否则 feedback 是「检查这些维度：completeness, correctness, clarity」——就是把 criteria 拼成一句话。
 2. 为什么这样设计：注释给的理由是确定性——Temporal 重放时 activity 结果由历史事件替代，但本地开发与 CI 不希望为了跑通流程去调真实模型。
 3. 代价：0.85 与 0.3 是两个魔法数，没有任何配置项能改；阈值 0.7 / 0.75 / 0.8 的调用方永远「通过」，阈值 0.9 的调用方永远「不通过」。
 4. 状态落点：无状态。它不读 Redis、不写 Postgres，纯函数式，重放安全。
*/
func (a *Activities) EvaluateResult(ctx context.Context, in EvaluateResultInput) (EvaluateResultOutput, error) { // nolint:revive
	// Very lightweight scoring:
	// - Empty or very short responses score low
	// - Otherwise return a neutral/high score with simple feedback
	// 极轻量打分：
	// - 空或过短的 response 给低分
	// - 其余给中性/高分，并附简单 feedback
	trimmed := strings.TrimSpace(in.Response)
	if trimmed == "" || len(trimmed) < 8 {
		return EvaluateResultOutput{
			Score:    0.3,
			Feedback: "Response seems too short or empty; add detail and specifics.",
		}, nil
	}

	// If criteria are provided, include them in feedback to guide improvements
	// 有 criteria 时把它写进 feedback，引导后续改进。
	var fb string
	if len(in.Criteria) > 0 {
		fb = "Check criteria: " + strings.Join(in.Criteria, ", ")
	} else {
		fb = "Looks reasonable; verify correctness and clarity."
	}

	/*
		[CH11][→下一站] 注意这个 activity 没有任何外部依赖：没有 HTTP 客户端、没有 provider、没有 model 选择——它是整条反思链上唯一不花钱的一跳。
		 1. 这也解释了为什么它被注册成普通 activity（registry 里一行 acts.EvaluateResult），MaximumAttempts=1 就够了：本地计算失败基本等于进程问题。
		 2. 下一站：go/orchestrator/internal/activities/synthesis.go :: SynthesizeResultsLLM | 跨边界字段变化：EvaluateResultOutput.Feedback（英文一句话）-> SynthesisInput.Context["reflection_feedback"] -> prompt 首段 IMPORTANT 行。
	*/
	return EvaluateResultOutput{
		/*
			[CH11][!坑点] 0.85 这个常量让「重试上限」变成一行永远不会执行的代码：仓库里只有 exploratory 传 0.9，其余是 react 0.7、research 0.8、scientific 0.75、DAG 读 yaml 的 0.7（配置加载失败才兜底 0.8）、模板层 0.7，0.85 永远不低于它们。
			 1. 触发条件：任何一次正常长度的答案（≥8 字符）。分数恒为 0.85，第一轮就判定达标，retryCount 永远停在 0，后面那段重写在这些链路上一次都不会执行。
			 2. 静默后果：除了 exploratory（阈值 0.9，一旦进入反思就白跑一次重写）之外，正常长度的答案在任何 strategy 上都只做「打分 + 原样返回」，一分钱的重写都不会发生；日志里那句「Response meets quality threshold」会稳定刷出。
			 3. 反过来的极端：答案短于 8 个字符（比如模型只回了一个「好」）时分数 0.3。MaxRetries=2 的四个调用方会因此触发一次重写，而重写用的还是同一批证据——花最多的钱去修最短的答案；react 与模板层 MaxRetries=1，连这一次都不会发生。
			 4. 业界做法：打分要由模型做（LLM-as-judge，带 rubric 与 few-shot）并做分数校准；或者至少让阈值与常量之间留出可配置区间，不要用硬编码浮点数互相打架。
		*/
		Score:    0.85,
		Feedback: fb,
	}, nil
}
