/*
[CH17][导读] 这个文件回答「预算不够时 ToT 会变成什么」：一张阈值表加一条降级链，从最贵的策略一路往下走到装得下为止。
 1. 角色：模板节点的预算闸门。策略 workflow（exploratory / scientific）完全不经过它。
 2. 必看：ToT 的阈值为什么是全场最高、降级链把 ToT 指向谁、循环的退出条件。
 3. 可跳过：阈值表的拷贝函数，只是防止调用方改到全局变量。
 4. 上下游：上游 template_workflow 的认知节点执行 → 本文件 → 下游注册表按降级后的名字取实现。
*/
/*
[CH18][导读] 这个文件只有两张表和一次循环，但它决定了「预算不够时辩论会被换成什么」。
 1. 角色：给模板引擎用的降级表——每个 pattern 一个 token 阈值，加一条「降到哪一档」的链。
 2. 必看：阈值表里辩论那一行、链里辩论指向反思、以及降级函数的循环写法。
 3. 可跳过：阈值表的拷贝函数，它只是防止调用方改到全局变量。
 4. 上下游：上游是模板工作流的节点执行（只有节点显式给了预算才会调）→ 本文件 → 下游注册表按新名字取实现。
*/
package patterns

import "maps"

// Budget thresholds (in tokens) for triggering degradation.
// Updated for modern LLMs with 128K+ context windows (2025).
// Previous thresholds were designed for GPT-3.5 era (4K-8K context).
// 降级阈值（token）已按 2025 年 128K+ context 窗口的 model 调整；
// 旧阈值是为 GPT-3.5 时代（4K-8K context）设计的。
/*
[CH17][★核心] 四档阈值里 ToT 拿的是最高的一档：低于八千 token 就不再尝试树探索。
 1. 这个数字不是拍脑袋的绝对成本，而是「这套模式最少需要多少 token 才可能跑出有意义的结果」——一次展开就要给出多个候选，预算太小只会得到几条半句话。
 2. 阈值随模型上下文窗口整体上调过一轮，注释里保留了旧值，说明这套数字是跟着模型能力走的经验值，不是从代码推导出来的。
 3. 只对模板节点生效：节点的预算字段为零时整段降级逻辑被跳过，所以同一个 pattern 在策略路径上永远不会被降级。
*/
/*
[CH18][★核心] 这张表是辩论模式唯一的降级依据：预算低于六千 token 就不配跑辩论，先降到反思，再不够就降到 ReAct。
 1. 阈值是按 2025 年的大上下文窗口调过的，注释里还留着旧值；也就是说同一条工作流在两年前会被降级，现在不会——行为变化藏在常量里，不在配置里。
 2. 降级只发生在模板路径：科学推理与探索流程是直接调辩论函数的，根本不经过这张表，所以那两条链没有预算降级。
 3. 收益是成本可预测：一个节点最多花它声明的预算量级；代价是辩论这个能力在低预算下会被静默换成别的模式，调用方拿到的仍是成功结果。
*/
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
/*
[CH17][跳过] 这个函数到文件结尾只是把全局阈值表复制一份返回，防止调用方改到共享 map，没有业务含义，直接跳过。
 1. 唯一值得注意的是它返回的是副本：调用方可以按模板覆盖阈值而不污染其它 workflow。
*/
func DegradationThresholds() map[PatternType]int {
	out := make(map[PatternType]int, len(defaultDegradeThresholds))
	maps.Copy(out, defaultDegradeThresholds)
	return out
}

// DegradeByBudget returns the most complex strategy that fits within the supplied budget.
// If no degradation is applied, the returned pattern matches the input.
// DegradeByBudget 返回在给定 budget 内可行的最复杂策略。
// 若未发生降级，返回的 pattern 与输入相同。
/*
[CH17][!避坑] 降级不是「降一档」，而是一个循环：当前这档装不下就换下一档，直到某一档的阈值低于预算，或者链走完。
 1. 所以一个预算很小的 ToT 节点会被一路降到链尾，而不是先降到思维链就停——中间每一档都要重新比较一次阈值。
 2. 循环的退出条件写得很稳：表里没有这一档、阈值非正、预算已经够用，三种情况都直接停，不会出现原地打转。
 3. 避开的是「只降一档」的实现：预算从八千掉到两千时，只降一档仍装不下，节点会在运行时被截断，而不是换成一个跑得完的便宜模式。
*/
/*
[CH18][!避坑] 降级最容易写成一步查表：预算极低时降一档还是超，于是要么硬跑要么报错。
 1. 这里写成循环：只要当前档的阈值还高于预算，就沿链再降一档，直到某一档装得下或者链走完；辩论可以连降两级到 ReAct。
 2. 预算是零或负数时直接原样返回，视为「没设预算」而不是「预算为零」——否则所有没配预算的节点都会被降到最便宜的模式。
 3. 避开的是「降了级还是超预算」这种半吊子降级，它比不降级更难查：日志里显示降级成功，账单上照样爆。
*/
func DegradeByBudget(strategy PatternType, budget int, thresholds map[PatternType]int) (PatternType, bool) {
	if budget <= 0 {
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
