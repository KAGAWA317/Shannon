package control

import "time"

// [SG2:go6.ctl.pause-query-then-signal] 暂停先拒终态再发信号：COMPLETED/FAILED 等判 FailedPrecondition，RUNNING 时用 control_state_v1 查一次去重，再发 pause_v1；信号只置内存 IsPaused，主流程到下一个检查点才停，随后写库 PAUSED 却丢弃错误（_ = UpdateTaskStatus），所以库里的状态不代表已停住。
// [SG2:go6.ctl.signal-names-contract] 四个名字 pause_v1 / resume_v1 / cancel_v1 / control_state_v1 是跨进程协议的字面量：发信号一侧按字符串匹配，改一个字符在途任务就收不到，且没有编译期报错；workflows 包用常量别名再导出一遍（SignalPause = control.SignalPause），两个名字是同一份值。

// Signal names for workflow control / 名字带 _v1 后缀：signal 名是对外契约，改名会让在途 workflow 收不到信号。
const (
	SignalPause       = "pause_v1"
	SignalResume      = "resume_v1"
	SignalCancel      = "cancel_v1"
	QueryControlState = "control_state_v1"
)

// PauseRequest is sent when pausing a workflow
// PauseRequest 在暂停 workflow 时发送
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

// [SG2:go6.ctl.state-in-memory] 暂停/取消的权威状态是 handler 内存里的这份快照：signal 只改它、不落库，PausedAt 与原因取自信号载荷，重放时按历史里的信号事件重建，不依赖服务器时钟。

// 精确判断某执行是否暂停只能发 control_state_v1 查询；库里只有 service 发信号后顺手写的粗粒度 PAUSED/RUNNING，写失败被静默丢弃，列表页的状态可能与 workflow 实际是否停住不一致。
// WorkflowControlState tracks pause/cancel state for query handlers / query handler 用它回报当前控制状态；signal 只改 workflow 内存状态，不落库。
type WorkflowControlState struct {
	IsPaused     bool      `json:"is_paused"`
	IsCancelled  bool      `json:"is_cancelled"`
	PausedAt     time.Time `json:"paused_at"`
	PauseReason  string    `json:"pause_reason,omitempty"`
	PausedBy     string    `json:"paused_by,omitempty"`
	CancelReason string    `json:"cancel_reason,omitempty"`
	CancelledBy  string    `json:"cancelled_by,omitempty"`
}
