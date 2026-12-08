/*
[CH17][导读] 这个文件把「思维树」拆成两半：跟模型打交道的只有 generateBranches 一个函数，其余全是本地的排队、打分、剪枝、选路。
 1. 角色：本章主干。读它的顺序应当是主循环、分支生成、评分、选路四段，其它都是这四段的辅助函数。
 2. 必看：默认值补齐、token 预算怎么摊到每个 thought、队列按分数排序的那一次 sort、剪枝判断、findBestPath 的平均分口径、回溯那一段。
 3. 可跳过：parseBranches 的编号与句子两套切法、getPathToNode 与 findNodeByID 的线性查找、synthesizeSolution 的字符串拼接。
 4. 上下游：上游是 exploratory 与 scientific 两个 strategy，下游只有 ExecuteAgent / ExecuteAgentWithBudget 两个 activity，再往下才是 agent-core 与 Python 的单发接口。
*/
package patterns

import (
	"fmt"
	"sort"
	"strings"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/constants"
	imodels "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/models"
	pricing "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	wopts "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows/opts"
	"go.temporal.io/sdk/workflow"
)

// TreeOfThoughtsConfig configures the tree-of-thoughts pattern
// TreeOfThoughtsConfig 配置 tree-of-thoughts（思维树）模式
type TreeOfThoughtsConfig struct {
	MaxDepth          int     // Maximum tree depth 注：最大树深度
	BranchingFactor   int     // Number of branches per node (2-4) 注：每个节点的分支数（2-4）
	EvaluationMethod  string  // "scoring", "voting", "llm" 注：取值："scoring"、"voting"、"llm"
	PruningThreshold  float64 // Minimum score to continue branch (0-1) 注：继续展开分支的最低分数（0-1）
	ExplorationBudget int     // Max total thoughts to explore 注：最多探索的 thought 总数
	BacktrackEnabled  bool    // Allow backtracking to promising branches 注：是否允许回溯到更有希望的分支
	ModelTier         string  // Model tier for thought generation 注：thought 生成使用的 model tier
}

// ThoughtNode represents a node in the thought tree
// ThoughtNode 表示 thought 树中的一个节点
type ThoughtNode struct {
	ID          string
	Thought     string
	Score       float64
	Depth       int
	ParentID    string
	Children    []*ThoughtNode
	TokensUsed  int
	IsTerminal  bool
	Explanation string
}

// TreeOfThoughtsResult contains the exploration result
// TreeOfThoughtsResult 保存探索结果
type TreeOfThoughtsResult struct {
	BestPath        []*ThoughtNode
	BestSolution    string
	TotalThoughts   int
	TreeDepth       int
	TotalTokens     int
	ExplorationTree *ThoughtNode // Root of the tree 注：树的根节点
	Confidence      float64
}

// TreeOfThoughts implements systematic exploration of solution paths
// This pattern explores multiple reasoning branches and selects the most promising path
// TreeOfThoughts 对求解路径做系统化探索
// 该模式探索多条推理分支，并选出最有希望的一条路径
func TreeOfThoughts(
	ctx workflow.Context,
	query string,
	context map[string]any,
	sessionID string,
	history []string,
	config TreeOfThoughtsConfig,
	opts Options,
) (*TreeOfThoughtsResult, error) {

	logger := workflow.GetLogger(ctx)
	logger.Info("Starting Tree-of-Thoughts exploration",
		"query", query,
		"max_depth", config.MaxDepth,
		"branching_factor", config.BranchingFactor,
	)

	// Set defaults
	// 设置默认值
	if config.MaxDepth == 0 {
		config.MaxDepth = 3
	}
	if config.BranchingFactor == 0 {
		config.BranchingFactor = 3
	}
	/*
		[CH17][★核心] 这一段决定树的形状从哪来：深度、广度、剪枝阈值、节点预算四项全部在这里兜底，调用方传零值就等于接受这套默认。
		 1. 广度被硬性截到四，理由是「便于管理」；深度不设上限，完全交给调用方。这个 pattern 允许很深的树，但不允许很宽的树。
		 2. 成本结构解释了这两个上限：一次展开只发一次请求，所以一个节点的代价是 1 而不是 N；整棵树的节点数约等于「分支数的深度次方」，宽度是底数、深度是指数。把宽度卡在 4，等于给这个指数式配一个小底数。
		 3. 这些数值只影响本次调用，不写回任何配置；重放时读到的是事件历史里那次 activity 的返回值，所以改默认值只影响新任务。
	*/
	if config.BranchingFactor > 4 {
		config.BranchingFactor = 4 // Cap for manageability 注：为便于管理而设上限
	}
	if config.PruningThreshold == 0 {
		config.PruningThreshold = 0.3
	}
	if config.ExplorationBudget == 0 {
		config.ExplorationBudget = 15
	}
	if config.EvaluationMethod == "" {
		config.EvaluationMethod = "scoring"
	}
	if config.ModelTier == "" {
		config.ModelTier = opts.ModelTier
		if config.ModelTier == "" {
			config.ModelTier = "medium"
		}
	}

	result := &TreeOfThoughtsResult{
		BestPath: make([]*ThoughtNode, 0),
	}

	// Initialize root node
	// 初始化根节点
	root := &ThoughtNode{
		ID:          "root",
		Thought:     query,
		Score:       1.0,
		Depth:       0,
		Children:    make([]*ThoughtNode, 0),
		IsTerminal:  false,
		Explanation: "Initial problem statement",
	}
	result.ExplorationTree = root

	// Track exploration budget
	// 跟踪探索预算
	thoughtsExplored := 0
	tokenBudgetPerThought := 0
	/*
		[CH17][★核心] 这里把「整个任务允许花的 token」除成「每个 thought 允许花的 token」，除数是节点预算而不是实际节点数。
		 1. 结果是一个单次调用的上限，不是累计账本：每次展开都拿同一个数字当 MaxTokens 传给 activity，没有任何地方拿它与已花总量做比较。
		 2. 于是预算的真实含义是「一次分支生成最多能写多长」，而不是「这棵树最多花多少」；树能花多少由节点预算单独管，两者互不校验。
		 3. 预算为零时下面会走另一条 activity（无预算版本），由 pattern 自己补记用量，所以「有没有预算」在这里同时决定了走哪条链路和谁负责记账。
	*/
	if opts.BudgetAgentMax > 0 {
		tokenBudgetPerThought = opts.BudgetAgentMax / config.ExplorationBudget
	}

	// Exploration queue (for BFS-like exploration with scoring)
	// 每轮按 score 排序取最高分节点展开，本质是带评分的 best-first，而非严格 BFS。
	queue := []*ThoughtNode{root}
	allNodes := []*ThoughtNode{root}

	// Main exploration loop
	// 主探索循环
	/*
		[CH17][★核心] 主循环只有两个退出条件：队列空了，或者已生成的节点数达到预算。没有任何「找到好答案就提前收工」的分支。
		 1. 也就是说搜索一定会把预算用光或把队列耗干，哪怕第一个分支已经是完美答案；提前停止只发生在单个分支被判为终态、不再入队这一层。
		 2. 循环里所有状态都是函数局部变量：队列、全量节点表、根节点、结果结构。它们不进 Redis、不进数据库，重启后靠 Temporal 重放这段代码重新算出来。
		 3. 能这样做的前提是循环体只依赖 activity 的返回值与本地纯函数；一旦有人在这里读时间、随机数或外部状态，重放就会算出不同的树，活动序列与历史对不上。
	*/
	for len(queue) > 0 && thoughtsExplored < config.ExplorationBudget {
		// Get most promising node (based on score)
		// 取最有希望的节点（按 score 判断）
		/*
			[CH17][★核心] 每轮开头按分数从高到低排一次队，取队首展开——所以这是 best-first，不是逐层铺开。
			 1. 差别很实际：逐层铺开会把一层铺满再往下，best-first 会顺着当前最高分一路往深里钻，直到那条链被剪掉或到深度上限，才回头处理同层的其它节点。
			 2. 排序的输入完全来自本地：分数由纯函数算出，节点顺序由解析顺序决定，所以同一份事件历史重放出来是同一条展开序列。
			 3. 分数并列时顺序由排序实现决定（sort.Slice 不稳定），关键词打分又极易并列；好在同一份历史每次排出来的顺序一致，确定性没有被破坏。
		*/
		sort.Slice(queue, func(i, j int) bool {
			return queue[i].Score > queue[j].Score
		})

		current := queue[0]
		queue = queue[1:]

		// Check depth limit
		// 检查深度限制
		if current.Depth >= config.MaxDepth {
			current.IsTerminal = true
			continue
		}

		logger.Info("Exploring thought node",
			"id", current.ID,
			"depth", current.Depth,
			"score", current.Score,
		)

		// Generate branches from current node
		// 从当前节点生成分支
		branches := generateBranches(
			ctx,
			current,
			query,
			config.BranchingFactor,
			context,
			sessionID,
			history,
			tokenBudgetPerThought,
			config.ModelTier,
			opts,
		)

		/*
			[CH17][!避坑] 预算扣的是「生成出来的节点数」，不是「发出去的调用数」，这两个口径差了整整一个分支因子。
			 1. 一次展开生成三个候选就扣三个名额，哪怕它们来自同一次请求、同一份 token 账单；所以节点预算除以分支因子，才是这棵树大概会发多少次请求。
			 2. 剪枝发生在扣完预算之后，被剪掉的候选照样占名额——这是对的，因为它们已经花过 token 了。
			 3. 避开的是按调用数计预算：那样「广度」就成了免费参数，把分支因子从三调到十，成本翻三倍而预算纹丝不动。
		*/
		thoughtsExplored += len(branches)
		result.TotalThoughts = thoughtsExplored

		// Evaluate and prune branches
		// 低于 PruningThreshold 的分支直接丢弃，不进 queue，用来控制探索规模。
		for _, branch := range branches {
			// Calculate score
			// 计算分数
			branch.Score = evaluateThought(ctx, branch, query, config.EvaluationMethod, opts)

			// Prune low-scoring branches
			// 剪掉低分分支
			/*
				[CH17][!避坑] 剪枝阈值来自「一减去可接受置信度」，而分数是另一套刻度：基础 0.5、每深一层减 0.05。两个数不同源，条件又是严格小于，结果在两个调用点的默认参数下都刚好不触发。
				 1. exploratory 深度 5、阈值 0.15，而评分在深度 5 的最低可能值也是 0.15；scientific 深度 3、阈值 0.25，最低值同样正好 0.25。两边都差一点点，判断永远不成立——真正限制规模的只有节点预算。
				 2. 这不是死代码，是给极端参数留的安全阀：阈值抬到 0.3，深度 3 那层的含糊节点才开始被丢掉。但它和评分不在同一把尺子上，抬多少会剪掉哪一层，只能靠试。
				 3. 要让它可调，得让阈值和评分同源：用同一套打分函数标定分位点，或者直接按排名剪固定比例；换算写在一个地方，并写清依据。
			*/
			if branch.Score < config.PruningThreshold {
				logger.Info("Pruning low-scoring branch",
					"id", branch.ID,
					"score", branch.Score,
				)
				continue
			}

			// Add to tree
			// 加入树中
			current.Children = append(current.Children, branch)
			allNodes = append(allNodes, branch)
			result.TotalTokens += branch.TokensUsed

			// Check if terminal (solution found or dead end)
			// 判断是否为终态（已得解或走进死胡同）
			if isTerminalThought(branch.Thought) {
				branch.IsTerminal = true
			} else {
				// Add to exploration queue
				// 加入探索队列
				queue = append(queue, branch)
			}
		}

		// Update tree depth
		// 更新树深度
		if current.Depth+1 > result.TreeDepth {
			result.TreeDepth = current.Depth + 1
		}
	}

	// Find best path through tree
	// 在树中找出最佳路径
	/*
		[CH17][★核心] 选路是一次全树深度优先遍历：走到叶子或终态节点就结算这条路径的平均分，取最高的一条。
		 1. 平均分把根节点算在内，而根的分数恒为一，等于给每条路径垫了一个满分起点；路径越短，这个满分项摊得越厚，短路径因此系统性占优。
		 2. 这与打分里的深度惩罚方向一致，两处叠加的结果是：只要浅层有个措辞漂亮的节点，它几乎一定赢过更完整但更深的推理。
		 3. 选路本身不调模型、不花 token，纯结构计算，所以它可以安全地放在 workflow 里，重放时结果完全一致。
	*/
	result.BestPath = findBestPath(root)

	// Generate final solution from best path
	// 基于最佳路径生成最终解
	if len(result.BestPath) > 0 {
		result.BestSolution = synthesizeSolution(result.BestPath, query)
		result.Confidence = calculatePathConfidence(result.BestPath)
	} else {
		/*
			[CH17][!防学歪] 这行「找不到可行路径」的兜底其实永远走不到：findBestPath 对没有子节点的根也会返回一条只含根的路径，长度不为零。
			 1. 于是零分支的失败会走到正常分支：拼出一段只有标题和空路径的文本，置信度算成 1.0 乘 1/(1+0.1) 约等于 0.909。
			 2. 这个 0.909 随后越过了下游两道升级门槛（0.85 与 0.9），辩论与反思都不跑，一个空答案以最高置信度返回给调用方。
			 3. 照抄得到的是最坏的故障形态：不报错、不降级、还跳过了所有补救环节。正确做法是把「有效分支数为零」当成显式失败，而不是让它落进正常路径。
		*/
		result.BestSolution = "No viable solution path found"
		result.Confidence = 0.0
	}

	// Backtrack if enabled and confidence is low
	// 仅在开启 backtrack 且置信度 < 0.5 时回看队列中剩余的高分分支。
	/*
		[CH17][!避坑] 回溯在这里是「重新算一遍路径分数」，不是「重新探索」：取队列里剩下的前三个节点，顺着父指针拼路径、算平均分，比当前高就换掉。
		 1. 全程零次模型调用，因为候选文本早在内存里；回溯的代价只是几次线性查找。
		 2. 这也意味着回溯看不到「还没生成过」的方向——它只能在已经付过钱的分支里重新挑，无法补救一个从根上就选错的展开顺序。
		 3. 避开的是把回溯实现成二次搜索：那样预算与延迟都会翻倍，而且第二次的结果与第一次不可比，等于把一次搜索变成两次独立搜索。
	*/
	if config.BacktrackEnabled && result.Confidence < 0.5 && len(queue) > 0 {
		logger.Info("Backtracking to explore alternative paths")

		// Explore top alternatives
		// 探索靠前的备选分支
		alternatives := queue[:min(3, len(queue))]
		for _, alt := range alternatives {
			altPath := getPathToNode(alt, allNodes)
			altConfidence := calculatePathConfidence(altPath)

			if altConfidence > result.Confidence {
				result.BestPath = altPath
				result.BestSolution = synthesizeSolution(altPath, query)
				result.Confidence = altConfidence
			}
		}
	}

	logger.Info("Tree-of-Thoughts completed",
		"total_thoughts", result.TotalThoughts,
		"tree_depth", result.TreeDepth,
		"best_path_length", len(result.BestPath),
		"confidence", result.Confidence,
		"tokens", result.TotalTokens,
	)

	return result, nil
}

// generateBranches creates child thoughts from current node
// generateBranches 从当前节点生成子 thought
/*
[CH17][★核心] 一次节点展开只发一次模型调用，让模型自己在一条回复里给出 N 个不同方向，再用文本解析切成 N 个节点。
 1. 喂进去的上下文只有父节点那一句话：prompt 里所谓「当前推理路径」取的是 parent.Thought，根到父的整条链并不在里面。所以深度三以上的节点，模型看到的其实是「上一步说了什么」，而不是「我们一路怎么走到这里」。
 2. 这决定了树的真实形态：它更像一层层的单步提议，最终那条「推理路径」是事后顺着父指针拼出来的，而不是模型真的沿着它思考过。
 3. 好处是每次调用的上下文恒定且很短，成本与深度线性相关；代价是深层节点容易跑题，因为历史只剩一句。
*/
func generateBranches(
	ctx workflow.Context,
	parent *ThoughtNode,
	originalQuery string,
	branchingFactor int,
	context map[string]any,
	sessionID string,
	history []string,
	tokenBudget int,
	modelTier string,
	opts Options,
) []*ThoughtNode {

	logger := workflow.GetLogger(ctx)
	branches := make([]*ThoughtNode, 0, branchingFactor)

	// Build branching prompt
	// 构造分支生成的 prompt
	branchPrompt := fmt.Sprintf(`Given this problem: %s

Current reasoning path: %s

Generate %d different next steps or approaches to explore. Each should be:
1. A distinct direction or method
2. Building on the current thought
3. Moving toward a solution

Format each as a clear, concise thought.`,
		originalQuery,
		parent.Thought,
		branchingFactor,
	)

	// Generate branches
	// 生成分支
	var branchResult activities.AgentExecutionResult
	/*
		[CH17][→下一站] 分支生成在这里跨出进程：有预算走带预算的 activity，没预算走普通 activity，两条路最终都落到 agent-core 再到 Python 的单发接口。
		 1. 跨边界字段变化：拼好的分支 prompt 变成 AgentExecutionInput.Query，节点 ID 变成 AgentID（tot-generator-父节点），父 workflow 标识被 context 里的 parent_workflow_id 覆盖，目的是让这一跳的流式事件挂到父任务的流上，而不是挂在一个临时 workflow 上。
		 2. 下一站：go/orchestrator/internal/activities/agent.go :: ExecuteAgent | 跨边界字段变化：AgentExecutionInput{Query, AgentID, Mode="exploration"} -> agent-core gRPC -> Python 的 AgentQuery，Mode 只是个字符串，Python 侧没有对应分支。
	*/
	if tokenBudget > 0 {
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if context != nil {
			if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			constants.ExecuteAgentWithBudgetActivity,
			activities.BudgetedAgentInput{
				AgentInput: activities.AgentExecutionInput{
					Query:            branchPrompt,
					AgentID:          fmt.Sprintf("tot-generator-%s", parent.ID),
					Context:          context,
					Mode:             "exploration",
					SessionID:        sessionID,
					UserID:           opts.UserID,
					History:          history,
					ParentWorkflowID: wid,
				},
				MaxTokens: tokenBudget,
				UserID:    opts.UserID,
				TaskID:    wid,
				ModelTier: modelTier,
			}).Get(ctx, &branchResult)
		if err != nil {
			logger.Warn("Failed to generate branches", "error", err)
			return branches
		}
	} else {
		// Determine parent workflow for streaming correlation
		// 确定用于流式关联的 parent workflow
		wid := workflow.GetInfo(ctx).WorkflowExecution.ID
		if context != nil {
			if p, ok := context["parent_workflow_id"].(string); ok && p != "" {
				wid = p
			}
		}
		err := workflow.ExecuteActivity(ctx,
			activities.ExecuteAgent,
			activities.AgentExecutionInput{
				Query:            branchPrompt,
				AgentID:          fmt.Sprintf("tot-generator-%s", parent.ID),
				Context:          context,
				Mode:             "exploration",
				SessionID:        sessionID,
				UserID:           opts.UserID,
				History:          history,
				ParentWorkflowID: wid,
			}).Get(ctx, &branchResult)
		if err != nil {
			logger.Warn("Failed to generate branches", "error", err)
			return branches
		}
		// Record branch generation usage when not budgeted
		// 未走预算路径时，补记分支生成的用量
		inTok := branchResult.InputTokens
		outTok := branchResult.OutputTokens
		if inTok == 0 && outTok == 0 && branchResult.TokensUsed > 0 {
			inTok = branchResult.TokensUsed * 6 / 10
			outTok = branchResult.TokensUsed - inTok
		}
		model := branchResult.ModelUsed
		if strings.TrimSpace(model) == "" {
			if m := pricing.GetPriorityOneModel(modelTier); m != "" {
				model = m
			}
		}
		provider := branchResult.Provider
		if strings.TrimSpace(provider) == "" {
			provider = imodels.DetectProvider(model)
		}
		recCtx := wopts.WithTokenRecordOptions(ctx)
		_ = workflow.ExecuteActivity(recCtx, constants.RecordTokenUsageActivity, activities.TokenUsageInput{
			UserID:       opts.UserID,
			SessionID:    sessionID,
			TaskID:       wid,
			AgentID:      fmt.Sprintf("tot-generator-%s", parent.ID),
			Model:        model,
			Provider:     provider,
			InputTokens:  inTok,
			OutputTokens: outTok,
			Metadata:     map[string]any{"phase": "tree_of_thoughts"},
		}).Get(recCtx, nil)
		wopts.RecordToolCostEntries(ctx, branchResult, opts.UserID, sessionID, wid)
	}

	// Parse generated branches
	// 解析生成的分支
	thoughts := parseBranches(branchResult.Response, branchingFactor)

	// Create thought nodes
	// 创建 thought 节点
	for i, thought := range thoughts {
		node := &ThoughtNode{
			ID:          fmt.Sprintf("%s-%d", parent.ID, i),
			Thought:     thought,
			Depth:       parent.Depth + 1,
			ParentID:    parent.ID,
			Children:    make([]*ThoughtNode, 0),
			TokensUsed:  branchResult.TokensUsed / len(thoughts), // Distribute tokens 注：按分支均摊 token
			IsTerminal:  false,
			Explanation: fmt.Sprintf("Branch %d from %s", i+1, parent.ID),
		}
		branches = append(branches, node)
	}

	return branches
}

// evaluateThought scores a thought node
// evaluateThought 对 thought 节点打分
/*
[CH17][!防学歪] 这套打分是英文关键词匹配：基础 0.5，命中解题词加 0.2，因果词与步骤词各加 0.1，含糊词减 0.1，再按深度每层减 0.05。它判的是措辞，不是正确性。
 1. 作为排序信号它是合格的：零成本、可重放、同一棵树排两次序结果一致，这三点在 workflow 里比「分数准不准」更值钱。声明出来的 voting 与 llm 两种方法从未实现，method 形参一次都没被读过。
 2. 但它绑死在英文措辞上：换成中文问题，词表全部落空，每个候选都拿同一个 0.5 再减深度分——排序退化成「谁先生成谁靠前」，剪枝一次都不触发。分数看着正常，实际是常量。
 3. 要迁移到别的语言或任务，评分必须换成本身可验证的信号：测试是否通过、工具是否核对得上、结论能否被引用支撑；再不济也要用与语言无关的结构量。换任务时先确认分数真的有区分度。
*/
func evaluateThought(
	ctx workflow.Context,
	node *ThoughtNode,
	originalQuery string,
	method string,
	opts Options,
) float64 {

	// Simple heuristic scoring
	// 纯关键词启发式：正向词加分、含糊词减分，再按深度惩罚，避免长链虚高。
	score := 0.5 // Base score 注：基础分

	// Check for solution indicators
	// 检查解题标志词
	thought := strings.ToLower(node.Thought)
	if strings.Contains(thought, "therefore") ||
		strings.Contains(thought, "solution") ||
		strings.Contains(thought, "answer") {
		score += 0.2
	}

	// Check for logical progression
	// 检查逻辑推进标志词
	if strings.Contains(thought, "because") ||
		strings.Contains(thought, "since") ||
		strings.Contains(thought, "thus") {
		score += 0.1
	}

	// Check for concrete steps
	// 检查具体步骤标志词
	if strings.Contains(thought, "step") ||
		strings.Contains(thought, "first") ||
		strings.Contains(thought, "next") {
		score += 0.1
	}

	// Penalize vague thoughts
	// 对含糊的 thought 扣分
	if strings.Contains(thought, "maybe") ||
		strings.Contains(thought, "perhaps") ||
		strings.Contains(thought, "might") {
		score -= 0.1
	}

	// Depth penalty (prefer shorter paths)
	// 深度惩罚（偏向更短的路径）
	score -= float64(node.Depth) * 0.05

	// Clamp between 0 and 1
	// 限制在 0 到 1 之间
	if score < 0 {
		score = 0
	}
	if score > 1 {
		score = 1
	}

	return score
}

// isTerminalThought checks if a thought represents a solution or dead end
// isTerminalThought 判断某个 thought 是否代表解或死胡同
func isTerminalThought(thought string) bool {
	lower := strings.ToLower(thought)

	// Solution indicators
	// 解题标志词
	solutionKeywords := []string{
		"the answer is",
		"therefore",
		"in conclusion",
		"final answer",
		"solution:",
		"result:",
	}

	for _, keyword := range solutionKeywords {
		if strings.Contains(lower, keyword) {
			return true
		}
	}

	// Dead end indicators
	// 死胡同标志词
	deadEndKeywords := []string{
		"impossible",
		"cannot be solved",
		"no solution",
		"contradiction",
	}

	for _, keyword := range deadEndKeywords {
		if strings.Contains(lower, keyword) {
			return true
		}
	}

	return false
}

// findBestPath finds the highest scoring path through the tree
// findBestPath 在树中找出得分最高的路径
func findBestPath(root *ThoughtNode) []*ThoughtNode {
	if root == nil {
		return nil
	}

	bestPath := []*ThoughtNode{}
	bestScore := 0.0

	// DFS to find all paths
	// 用路径平均分而非累积分比较，否则更长的路径天然占优。
	var findPaths func(node *ThoughtNode, currentPath []*ThoughtNode, currentScore float64)
	findPaths = func(node *ThoughtNode, currentPath []*ThoughtNode, currentScore float64) {
		currentPath = append(currentPath, node)
		currentScore += node.Score

		// If terminal or leaf, check if best
		// 若已是终态或叶子节点，比较是否为最优
		if node.IsTerminal || len(node.Children) == 0 {
			avgScore := currentScore / float64(len(currentPath))
			if avgScore > bestScore {
				bestScore = avgScore
				bestPath = make([]*ThoughtNode, len(currentPath))
				copy(bestPath, currentPath)
			}
			return
		}

		// Explore children
		// 展开子节点
		for _, child := range node.Children {
			findPaths(child, currentPath, currentScore)
		}
	}

	findPaths(root, []*ThoughtNode{}, 0)
	return bestPath
}

// getPathToNode reconstructs path from root to given node
// getPathToNode 重建从根节点到目标节点的路径
func getPathToNode(target *ThoughtNode, allNodes []*ThoughtNode) []*ThoughtNode {
	path := []*ThoughtNode{}
	current := target

	// Build path backwards
	// 反向拼出路径
	for current != nil {
		path = append([]*ThoughtNode{current}, path...)

		// Find parent
		// 查找父节点
		if current.ParentID == "" {
			break
		}

		parent := findNodeByID(current.ParentID, allNodes)
		current = parent
	}

	return path
}

// findNodeByID finds a node by ID in the list
// findNodeByID 在列表中按 ID 查找节点
func findNodeByID(id string, nodes []*ThoughtNode) *ThoughtNode {
	for _, node := range nodes {
		if node.ID == id {
			return node
		}
	}
	return nil
}

// synthesizeSolution creates final answer from best path
// synthesizeSolution 根据最佳路径生成最终答案
func synthesizeSolution(path []*ThoughtNode, query string) string {
	if len(path) == 0 {
		return "No solution found"
	}

	// Build solution narrative
	// 组织解的叙述
	var solution strings.Builder
	fmt.Fprintf(&solution, "Solution to: %s\n\n", query)
	solution.WriteString("Reasoning path:\n")

	for i, node := range path {
		if i == 0 {
			continue // Skip root 注：跳过根节点
		}
		fmt.Fprintf(&solution, "%d. %s\n", i, node.Thought)
	}

	// Add final answer if present
	// 若有最终答案则追加
	lastNode := path[len(path)-1]
	if lastNode.IsTerminal {
		fmt.Fprintf(&solution, "\nFinal Answer: %s", lastNode.Thought)
	}

	return solution.String()
}

// calculatePathConfidence calculates confidence for a solution path
// calculatePathConfidence 计算某条解路径的置信度
func calculatePathConfidence(path []*ThoughtNode) float64 {
	if len(path) == 0 {
		return 0.0
	}

	totalScore := 0.0
	for _, node := range path {
		totalScore += node.Score
	}

	// Average score with depth penalty
	// 平均分并施加深度惩罚
	avgScore := totalScore / float64(len(path))
	depthPenalty := 1.0 / (1.0 + float64(len(path))*0.1)

	return avgScore * depthPenalty
}

// parseBranches extracts individual thoughts from response
// parseBranches 从响应中抽取各条 thought
/*
[CH17][跳过] 从这里到文件结尾是解析与拼装工具：编号行切分、句子兜底切分、父指针回溯、最终文本拼接，阅读时可直接跳到文件末尾。
 1. 只需带走一个事实：模型不按格式回答时，解析会退化成按句号切分，于是「分支」可能只是半句话；条数不足时树会变窄，但流程不会报错。
 2. 结论：这一段决定的是文本质量而不是搜索逻辑，与「树怎么长、预算怎么扣」无关。
*/
func parseBranches(response string, expectedCount int) []string {
	thoughts := []string{}

	// Look for numbered items
	// 查找编号条目
	lines := strings.SplitSeq(response, "\n")
	for line := range lines {
		line = strings.TrimSpace(line)

		// Check for numbered points
		// 检查是否为编号要点
		if strings.HasPrefix(line, "1.") ||
			strings.HasPrefix(line, "2.") ||
			strings.HasPrefix(line, "3.") ||
			strings.HasPrefix(line, "4.") ||
			strings.HasPrefix(line, "-") ||
			strings.HasPrefix(line, "•") {
			// Remove prefix
			// 去掉前缀
			thought := strings.TrimLeft(line, "1234567890.-• ")
			if len(thought) > 10 {
				thoughts = append(thoughts, thought)
			}
		}
	}

	// If not enough structured thoughts, split by sentences
	// 结构化 thought 不足时，按句子切分
	if len(thoughts) < expectedCount {
		sentences := strings.SplitSeq(response, ". ")
		for sent := range sentences {
			if len(thoughts) >= expectedCount {
				break
			}
			if len(sent) > 20 && !util.ContainsString(thoughts, sent) {
				thoughts = append(thoughts, sent)
			}
		}
	}

	// Limit to expected count
	// 截断到期望条数
	if len(thoughts) > expectedCount {
		thoughts = thoughts[:expectedCount]
	}

	return thoughts
}
