/*
[CH16][导读] 整个文件只有三个结构体，但它是交接的载荷清单：进子 workflow 的、在子 workflow 内部用的、回来的，各一个。
 1. 角色：跨包契约。workflow 层与 strategies 层各自定义一份，不能互相引用，只能手工搬字段。
 2. 必看：任务输入里的会话字段与父 workflow 字段、消息结构只有三个字段、结果结构里的 metadata 是自由格式。
 3. 可跳过：其余字段都是同名的标量，搬来搬去没有逻辑。
 4. 上下游：上游是 router 的转换函数；下游是各策略 workflow 与 agent 调用。
*/
package strategies

import (
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"time"
)

// TaskInput represents the input to a workflow
// workflow 的输入契约：字段只增不改，改名或删除会让在途 workflow 的历史重放失败。
/*
[CH16][★核心] 这个结构体就是全部交接载荷，里面没有为 handoff 单独设计的字段：没有交接原因、没有目标能力、没有回传地址。
 1. 上下文跟着走的方式是「整包透传」：查询、请求 context、会话 context、历史窗口、预分解计划、工具建议、父 workflow ID，全在一个结构里塞给子 workflow。
 2. 字段只增不改是硬约束：改名或删字段会让在途任务的历史重放失败，所以这套契约只能往上长，不能清理。
 3. 状态归属：结构体序列化进子 workflow 的事件历史，成为重放的输入；父 workflow 之后再改自己的副本，子那边看不到。
*/
type TaskInput struct {
	Query     string
	UserID    string
	TenantID  string
	SessionID string
	Context   map[string]any
	Mode      string

	TemplateName    string
	TemplateVersion string
	DisableAI       bool

	// Session context for multi-turn conversations
	// 多轮续接靠这两个字段：History 是近期消息，SessionCtx 是跨轮持久化 context。
	History    []Message      // Recent conversation history 注：近期对话历史
	SessionCtx map[string]any // Persistent session context 注：跨轮持久的 session context

	// Human intervention settings
	// 人工审批开关；ApprovalTimeout 为 0 时走全局默认值。
	RequireApproval bool // Whether to require human approval for this task 注：该 task 是否需要人工审批
	ApprovalTimeout int  // Timeout in seconds for human approval (0 = use default) 注：人工审批的 timeout 秒数（0 = 使用默认值）

	// Workflow behavior flags (deterministic per-run)
	// 必须 per-run 确定：重放时取值若变化，workflow 会被判定为非确定性。
	BypassSingleResult bool // If true, return single successful result directly 注：为 true 时直接返回单个成功结果

	// Parent workflow ID for event streaming (used by child workflows)
	// child workflow 用它把 event 汇到 parent 的 stream，避免前端收到重复的 stream。
	ParentWorkflowID string // Parent workflow ID for unified event streaming 注：用于统一 event streaming 的 parent workflow ID

	// Optional: preplanned decomposition to avoid re-decompose
	// 可选：复用上游已算好的 decomposition，省一次 LLM 调用。
	PreplannedDecomposition *activities.DecompositionResult
}

// Message represents a conversation message
// Message 表示一条对话消息
/*
[CH16][→下一站] 会话历史在这里只剩三个字段：角色、正文、时间。附件引用、单条 token、成本全都没了。
 1. 这不是压缩，是两份同名结构之间的手工搬运留下的缝：上游那份有 metadata，这一份没有，转换时逐字段赋值，多的字段静默消失。
 2. 下一站：go/orchestrator/internal/workflows/orchestrator_router.go :: convertToStrategiesInput | 跨边界字段变化：上游消息的 metadata（tokens_used、cost_usd、附件）被丢弃，只保留角色、正文、时间戳。
*/
type Message struct {
	Role      string
	Content   string
	Timestamp time.Time
}

// TaskResult represents the result of a workflow execution
// Metadata 由各 strategy 自行填充，字段不固定，读取方需按需断言。
/*
[CH16][!避坑] 交接回来的东西没有 schema：成功标志、正文、token 数之外，其余全部塞进一个自由格式的 metadata，由每个策略自己决定填什么。
 1. 平时写编排容易假设「子任务返回的结构是稳定的」，然后父层直接读某个键；这里读不到不会报错，只会拿到空值，故障表现是结果缺一块。
 2. 这段的处理是保留而非校验：父层把子 workflow 的 metadata 原样往上传，包括失败时的部分结果与阶段标记，所以失败也能带走已完成的部分。
 3. 代价是读取方必须按需断言类型，字段名一改就是跨进程的隐式破坏，编译器不会提醒。
*/
type TaskResult struct {
	Result       string
	Success      bool
	TokensUsed   int
	ErrorMessage string
	Metadata     map[string]any
}
