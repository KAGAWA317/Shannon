package control

import "time"

/*
[CH21][导读] 这个文件只有一件事：把控制信号的三个名字、三种载荷和一份状态快照钉成对外契约。
 1. 角色：信号名与查询名是跨进程协议的一半，另一半在发信号的那一侧；名字改一个字符，在途任务就收不到。
 2. 必看：名字为什么带版本后缀、状态快照里哪些字段是给前端看的。
 3. 可跳过：三个请求体的字段定义，它们只描述载荷形状。
 4. 上下游：上游是 HTTP 或 gRPC 的控制接口；下游是控制器的信号循环与查询处理器。
*/
/*
[CH21][→下一站] 这四个名字是协议的一半，另一半在发信号的那一侧：谁把 pause_v1 发进 Temporal，谁就要和这里的常量逐字对齐。
 1. 带过去的是执行 ID 与请求体（原因、发起人）；回来的是控制状态从 false 变 true，而且要等主流程走到下一个检查点才生效。
 2. 下一站：go/orchestrator/internal/server/service.go :: OrchestratorService.PauseTask | 跨边界字段变化：PauseTaskRequest{TaskId, Reason} → 先 QueryWorkflow(control_state_v1) 判重 → SignalWorkflow(taskID, "pause_v1", PauseRequest{Reason, RequestedBy})。
*/
// Signal names for workflow control
// 名字带 _v1 后缀：signal 名是对外契约，改名会让在途 workflow 收不到信号。
const (
	SignalPause       = "pause_v1"
	SignalResume      = "resume_v1"
	SignalCancel      = "cancel_v1"
	QueryControlState = "control_state_v1"
)

// PauseRequest is sent when pausing a workflow
// PauseRequest 在暂停 workflow 时发送
/*
[CH21][跳过] 此处到文件结束是三个形状相同的请求体，阅读时直接跳过。
 1. 它们只差语义：谁发起的、为什么发，用来写审计与前端提示。
 2. 结论：跳过不影响理解控制协议，重要的是信号名与状态快照。
*/
type PauseRequest struct {
	Reason      string `json:"reason"`
	RequestedBy string `json:"requested_by"`
}

// ResumeRequest is sent when resuming a paused workflow
// ResumeRequest 在恢复已暂停的 workflow 时发送
type ResumeRequest struct {
	Reason      string `json:"reason"`
	RequestedBy string `json:"requested_by"`
}

// CancelRequest is sent when gracefully cancelling a workflow
// CancelRequest 在优雅取消 workflow 时发送
type CancelRequest struct {
	Reason      string `json:"reason"`
	RequestedBy string `json:"requested_by"`
}

// WorkflowControlState tracks pause/cancel state for query handlers
// query handler 用它回报当前控制状态；signal 只改 workflow 内存状态，不落库。
/*
[CH21][★核心] 暂停状态是一份纯内存快照，只能通过查询接口读——这是「状态在哪一层」最直白的答案。
 1. 信号只改内存、不写库；要判断某个执行当前是否暂停，唯一可靠的办法是向 Temporal 发查询，读这份结构。
 2. 收益是零存储依赖：不用为控制状态建表、不用一致性协议，重放时按信号事件重建。
 3. 代价是外部系统看不见：列表页想显示「已暂停」，必须逐个执行查询，没法一条 SQL 扫出来。
 4. 重启后的行为：worker 恢复时重放历史，信号事件重新投递，状态自己长回来。
*/
type WorkflowControlState struct {
	IsPaused     bool      `json:"is_paused"`
	IsCancelled  bool      `json:"is_cancelled"`
	PausedAt     time.Time `json:"paused_at"`
	PauseReason  string    `json:"pause_reason,omitempty"`
	PausedBy     string    `json:"paused_by,omitempty"`
	CancelReason string    `json:"cancel_reason,omitempty"`
	CancelledBy  string    `json:"cancelled_by,omitempty"`
}
