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
/*
[CH06][导读] 这个短文件里没有一行在管去重——去重全在数据库那个部分唯一索引里，代码只是把 seq 原样塞进去，包括 0。
 1. 角色：event_logs 的唯一写入口。补 uuid、补 timestamp、空串转 NULL，然后把幂等整个甩给 ON CONFLICT DO NOTHING：冲突不报错，调用方以为写成功了。
 2. 必看：SaveEventLog（冲突静默成功，这是历史缺段却毫无告警的直接原因）、nullIfEmpty（agent_id 与 stream_id 的空串转 NULL，否则空串会变成一个真实值参与查询和索引）。
 3. 可跳过：从 EventLog 字段声明到 SaveEventLog 之前整段略过——字段与迁移脚本一一对得上，没有隐藏语义；真正要读的只有 INSERT 里那句 ON CONFLICT 的 WHERE。
 4. 上下游：上游 streaming/manager.go::persistWorker（单协程、每批共用一个 5 秒 context 逐条写）→ 本文件 → 下游 Postgres 的 event_logs 表与唯一索引 uq_event_logs_wf_type_seq。
*/
func (c *Client) SaveEventLog(ctx context.Context, e *EventLog) error {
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

/*
[CH06][→下一站] 最后这个几行的函数只做空串转 NULL，看完就离开；Go 侧的写入端到此为止。
 1. 这里看到的失败都不会冒泡：INSERT 冲突返回 nil、整批超时只 Warn、队列满只记一行日志——上层没有任何重试或补偿。
 2. 下一站回到事件的源头：python/llm-service/llm_service/events.py —— 看 Python 侧为什么连日志都不留，以及它的队列上限为什么是 1000。
*/
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
