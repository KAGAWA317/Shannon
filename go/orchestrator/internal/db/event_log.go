package db

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// EventLog represents a persisted streaming event row.
// EventLog 表示一条持久化的 streaming event 记录。
type EventLog struct {
	ID         uuid.UUID `json:"id"`
	WorkflowID string    `json:"workflow_id"`
	Type       string    `json:"type"`
	AgentID    string    `json:"agent_id,omitempty"`
	Message    string    `json:"message,omitempty"`
	Payload    JSONB     `json:"payload,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
	Seq        uint64    `json:"seq,omitempty"`
	StreamID   string    `json:"stream_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// SaveEventLog inserts a new event_logs row.
// SaveEventLog 插入一条新的 event_logs 记录。
func (c *Client) SaveEventLog(ctx context.Context, e *EventLog) error {
	// [SG2:go6.eventlog.only-writer] SaveEventLog 是 event_logs 的唯一写入口（Python 侧不碰这张表）：补 uuid、Timestamp 与 CreatedAt 各自为零才补，再把 agent_id/stream_id 的空串转 NULL。
	// 传 nil 事件直接 return nil，不报错也不写；SQL 错误原样上抛、没有重试或包装，写失败的唯一信号就是这一个 err。
	// message、payload、seq 原样绑定：message 的空串会存成 ''，与 agent_id/stream_id 的 NULL 不是一回事。
	if e == nil {
		return nil
	}
	if e.ID == uuid.Nil {
		e.ID = uuid.New()
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now()
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now()
	}

	// [SG2:go6.insql-eventlog-seq-zero] 幂等键是 (workflow_id, type, seq)，但代码永远传 seq，0 也是合法值，于是 WHERE seq IS NOT NULL 这层保护在运行期从不生效。
	// 后果：一次 Incr 失败之后，该 workflow 该类型的后续事件全部 DO NOTHING——插入不报错、返回 nil、调用方以为写成功，历史从此缺段且无告警。
	// 正常路径下这条部分唯一索引确实挡住了 Temporal 重试带来的重复事件，这是它存在的正当理由；问题只在于零被当成了有效号。
	_, err := c.db.ExecContext(ctx, `
        INSERT INTO event_logs (
            id, workflow_id, type, agent_id, message, payload, timestamp, seq, stream_id, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
        /*
        	[CH06][★核心] 幂等键是 (workflow_id, type, seq)，但代码永远传 seq（哪怕是 0），所以 WHERE seq IS NOT NULL 这个保护条件在运行期一次都不会生效。
        	 1. 机制：迁移脚本建的是部分唯一索引 uq_event_logs_wf_type_seq，条件是 WHERE seq IS NOT NULL；SaveEventLog 直接把 uint64 的 Seq 绑进去，0 也是合法值，于是所有没拿到号的事件共享同一个键。
        	 2. 后果：一次 Incr 失败之后，该 workflow 该类型的后续事件全部 DO NOTHING——插入不报错、返回 nil、调用方以为写成功了；历史从此缺段且无任何告警。
        	 3. 重复语义的另一面：正常路径下这条索引确实挡住了 Temporal 重试带来的重复事件（同一 seq 同一 type 只留一行），这是它存在的正当理由；问题只在于零被当成了有效号。
        	 4. 修法（未实施）：seq 为 0 时传 NULL，让部分索引真正跳过；或在 Publish 里对 Incr 失败做一次本地兜底（时间戳纳秒低位）而不是留 0。
        */
        ON CONFLICT (workflow_id, type, seq) WHERE seq IS NOT NULL DO NOTHING
    `, e.ID, e.WorkflowID, e.Type, nullIfEmpty(e.AgentID), e.Message, e.Payload, e.Timestamp, e.Seq, nullIfEmpty(e.StreamID), e.CreatedAt)
	return err
}

func nullIfEmpty(s string) any {
	// [SG2:go6.eventlog.null-if-empty] 这个函数只做一件事：s == "" 就返回 nil，否则原样返回 s；不 trim、不判纯空白，返回类型是 any。
	// 后果是库里同一列出现两种「空」：agent_id 与 stream_id 走这里存 NULL，message 直接绑定存 ''，查询要两种都写才不会漏。
	if s == "" {
		return nil
	}
	return s
}
