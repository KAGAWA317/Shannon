package strategies

// [SG2:go6.strat.types.three-structs] 这个文件只有三个结构体，却是跨包契约的全部：进来的 TaskInput、内部传的 Message、回去的 TaskResult。
// workflow 包与 strategies 包各定义一份同名结构，不能互相引用，只能靠 orchestrator_router.go 的两个转换函数逐字段搬；加字段要三处一起改，漏一处就静默丢值。
// 改名或删字段会让在途 workflow 的历史重放失败，所以这套契约只能往上长、不能清理。
import (
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	"time"
)

// [SG2:go6.strat.types.taskinput-no-handoff-fields] 这是整包透传，没有为交接设计的字段：没有交接原因、没有目标能力、没有回传地址，只有 Query/Context/History/ParentWorkflowID 这类通用位。

// 所以「为什么交给这个策略」不随载荷走：子 workflow 只看到 query 与 context，判断依据要么在 query 文本里、要么在 context 的约定键里，没有 schema；结构体序列化进子 workflow 的事件历史成为重放输入，父之后再改自己的副本，子那边看不到。
// TaskInput represents the input to a workflow / workflow 的输入契约：字段只增不改，改名或删除会让在途 workflow 的历史重放失败。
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

// [SG2:go6.strat.types.message-three-fields] 会话历史过这条边界只剩角色、正文、时间：上游消息的 metadata（tokens_used、cost_usd、附件）在 convertToStrategiesInput 逐字段赋值时静默消失。

// 这不是压缩，是两份同名结构之间的手工搬运：上游有 metadata 这一格、这里没有，转换不报错也不告警；后果是 strategies 层拿不到单条成本与附件，靠历史做计费回溯或取图的逻辑在这一侧无数据可用。
// Message represents a conversation message / Message 表示一条对话消息
type Message struct {
	Role      string
	Content   string
	Timestamp time.Time
}

// [SG2:go6.strat.types.taskresult-metadata-freeform] 回来只有 Result/Success/TokensUsed/ErrorMessage 四个定字段，其余全塞进自由格式的 Metadata，由每个策略自己决定填什么。

// 父层把这些键原样往上传、不校验也不补默认值，读不到只会拿到空值，故障表现是结果缺一块而不是报错；读取方必须自己断言类型，scheduled_task_workflow 逐个 try float64/int，还要同时兼容 total_tokens 与 model 两种拼写。
// TaskResult represents the result of a workflow execution / Metadata 由各 strategy 自行填充，字段不固定，读取方需按需断言。
type TaskResult struct {
	Result       string
	Success      bool
	TokensUsed   int
	ErrorMessage string
	Metadata     map[string]any
}
