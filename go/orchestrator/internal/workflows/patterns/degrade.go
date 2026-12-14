package patterns

import "maps"

// Budget thresholds (in tokens) for triggering degradation.
// Updated for modern LLMs with 128K+ context windows (2025).
// Previous thresholds were designed for GPT-3.5 era (4K-8K context).
// 降级阈值（token）已按 2025 年 128K+ context 窗口的 model 调整；
// 旧阈值是为 GPT-3.5 时代（4K-8K context）设计的。
var defaultDegradeThresholds = map[PatternType]int{
	PatternTreeOfThoughts: 8000, // Was 2000 注：原为 2000
	PatternChainOfThought: 4000, // Was 1000 注：原为 1000
	PatternDebate:         6000, // Was 1500 注：原为 1500
	PatternReflection:     3000, // Was 800 注：原为 800
}

// degradeChain defines the next strategy when degrading from a given pattern.
// degradeChain 定义从某个 pattern 降级时采用的下一档策略。
var degradeChain = map[PatternType]PatternType{
	PatternTreeOfThoughts: PatternChainOfThought,
	PatternChainOfThought: PatternReact,
	PatternDebate:         PatternReflection,
	PatternReflection:     PatternReact,
}

// DegradationThresholds returns a copy of the default thresholds map.
// DegradationThresholds 返回默认阈值表的副本。
func DegradationThresholds() map[PatternType]int {
	// [SG2:go6.degrade.file-two-tables] 这个文件只有两张表加一次循环：四档 token 阈值与一条降级链，决定模板节点预算不足时被换成哪个 pattern；把它当成策略路径的预算保护会高估覆盖面。
	// 只有 node.BudgetMax>0 的模板节点经过这里，scientific/exploratory 直接调 pattern 函数、从不降级；表里只有四个 pattern，react 与 ensemble 没有阈值。
	// 降级是静默的成功路径：调用方拿到换过的名字与 true，节点照常执行，返回值里没有「原本要跑 ToT」的痕迹，只有日志、指标与 metadata。
	// [SG2:go6.degrade.tot-8000] ToT 的阈值是四档里最高的 8000 token：低于它就不再尝试树探索，直接换下一档。
	// 8000 不是实测成本而是经验下限（注释里留着 Was 2000），随 128K 上下文整体上调过一轮；换模型不会自动改这个数，行为变化藏在常量里。
	// 只对模板节点生效，节点不写 budget 就完全绕过；阈值被覆盖成 0 时该 pattern 的降级被关掉，因为 0 会直接命中退出条件。
	// [SG2:go6.degrade.debate-6000] debate 的阈值是 6000、链上指向 reflection（3000）再到 react：预算 2000 的辩论节点会连降两级，最后按 react 跑。
	// 降级只看节点声明的预算，不看历史用量，也不看节点是否真的需要辩论；调用方拿到的是成功结果，不会知道辩论没跑。
	// 阈值是全局常量、按 2025 年窗口调过（Was 1500），同一份模板在两年前会被降级而现在不会。
	// [SG2:go6.degrade.thresholds-copy] 这个函数返回阈值表的副本而不是全局 map：调用方按模板改写阈值时不会污染其它 workflow。
	// 副本正是 loadPatternThresholds 的写入对象（全仓唯一调用点），它只覆盖表里已有的键，新键如 react 会被静默忽略。
	// 不返回副本的话，一次请求的阈值覆盖会留到下一次请求，降级行为随调用顺序漂移。
	out := make(map[PatternType]int, len(defaultDegradeThresholds))
	maps.Copy(out, defaultDegradeThresholds)
	return out
}

// DegradeByBudget returns the most complex strategy that fits within the supplied budget.
// If no degradation is applied, the returned pattern matches the input.
// DegradeByBudget 返回在给定 budget 内可行的最复杂策略。
// 若未发生降级，返回的 pattern 与输入相同。
func DegradeByBudget(strategy PatternType, budget int, thresholds map[PatternType]int) (PatternType, bool) {
	if budget <= 0 {
		// [SG2:go6.degrade.loop-not-one-step] 降级是循环而不是查一次表：当前档阈值仍高于预算就沿链再降一档，直到某档装得下或链走完。
		// 三个出口都直接 break：表里没有这一档、阈值非正、预算已够；链上没有下一档也停，所以 react 是链的终点。
		// budget<=0 原样返回 false（「没设预算」不是「预算为零」）；返回的 bool 只表示换过档，不保证终点这档一定装得下。
		return strategy, false
	}

	table := thresholds
	if table == nil {
		table = defaultDegradeThresholds
	}

	current := strategy
	degraded := false

	for {
		threshold, ok := table[current]
		if !ok || threshold <= 0 || budget >= threshold {
			break
		}
		next, ok := degradeChain[current]
		if !ok || next == "" {
			break
		}
		current = next
		degraded = true
	}

	return current, degraded
}
