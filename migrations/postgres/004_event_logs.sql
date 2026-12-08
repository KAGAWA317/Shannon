-- Shannon Platform - Event Logs for Audit Trail
-- Migration: 004_event_logs.sql
-- Purpose: Store streaming events permanently for audit and historical replay

-- ══════════════════════════════════════════════════════════════════
-- [CH22][导读] 这个迁移只做一件事：给「已经发出去的事件」留一份可查询的冷副本，外加一个顺手补的列。
--   1. 角色：Redis 流负责在线推送与 24 小时内的续传，这张表负责离线查询、审计与刷新页面后的历史时间线。
--   2. 必看：表里三列的组合含义（workflow_id 定位、seq 排序、stream_id 指回 Redis 消息）与末尾那个部分唯一索引。
--   3. 可跳过：中间六个普通索引与给 task_executions 补 response 列的匿名块，前者是查询优化，后者是历史补丁。
--   4. 上下游：上游是 streaming 管理器的落库队列，下游是时间线接口与运维的 SQL 查询，没有代码会反向写这张表。
-- ══════════════════════════════════════════════════════════════════
-- ══════════════════════════════════════════════════════════════════
-- [CH22][★核心] 表结构与流式事件一一对应，但刻意多了两个字段，把它从「日志」变成「可对齐的时间线」。
--   1. seq 是流上的顺序号，也是这条记录的唯一排序依据；stream_id 是 Redis 消息 ID，用来在流与表之间做对账——线上排查时先拿到流消息，再按它反查表里的同一条。
--   2. payload 用 JSONB 而不是拆列，是因为事件类型太多、字段各不相同，拆列会让每次加事件类型都要改表；代价是查询要靠表达式索引，写侧要保证可序列化。
--   3. 状态归属：表是持久层，重启不丢；流只有 24 小时寿命，所以超过一天的历史只剩这张表。同一个事件因此在两个地方各有一份，且两份的完整性不同——这是本章「流与表分工」的物理形态。
-- ══════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS event_logs (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id VARCHAR(255) NOT NULL,
    task_id UUID,  -- Nullable, no foreign key as it's not used in the application
    type VARCHAR(100) NOT NULL,
    agent_id VARCHAR(255),
    message TEXT,
    payload JSONB DEFAULT '{}',
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    seq BIGINT,
    stream_id VARCHAR(64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for efficient querying
-- ══════════════════════════════════════════════════════════════════
-- [CH22][跳过] 此处到 `DO $$` 之前是六个普通索引，阅读时直接跳过：它们只回答「按什么查快」，不改变任何写入语义。
--   1. 唯一值得记的组合是 (workflow_id, seq) 与 (workflow_id, timestamp DESC)：前者服务顺序回放，后者服务「最近发生了什么」。
--   2. 跳过它们不影响理解事件怎么落库，真正决定语义的是上面那个唯一索引与写入方的批量策略。
-- ══════════════════════════════════════════════════════════════════
CREATE INDEX IF NOT EXISTS idx_event_logs_workflow_id ON event_logs(workflow_id);
CREATE INDEX IF NOT EXISTS idx_event_logs_task_id ON event_logs(task_id);
CREATE INDEX IF NOT EXISTS idx_event_logs_type ON event_logs(type);
CREATE INDEX IF NOT EXISTS idx_event_logs_ts ON event_logs(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_event_logs_seq ON event_logs(workflow_id, seq);
CREATE INDEX IF NOT EXISTS idx_event_logs_workflow_ts ON event_logs(workflow_id, timestamp DESC);

-- Add response column to task_executions table if it doesn't exist
-- This stores the final task response for easy retrieval
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'task_executions' AND column_name = 'response'
    ) THEN
        ALTER TABLE task_executions ADD COLUMN response JSONB DEFAULT '{}';
        CREATE INDEX idx_task_executions_response ON task_executions USING GIN (response);
    END IF;
END $$;

COMMENT ON TABLE event_logs IS 'Persistent copy of streaming events for audit/history and UI replay';
COMMENT ON COLUMN event_logs.workflow_id IS 'Temporal workflow ID or task identifier';
COMMENT ON COLUMN event_logs.type IS 'Event type (e.g., TASK_STARTED, AGENT_ASSIGNED, TOOL_CALLED)';
COMMENT ON COLUMN event_logs.seq IS 'Sequential number for event ordering within a workflow';
-- ══════════════════════════════════════════════════════════════════
-- [CH22][→下一站] 表看完了，去看谁在写：写入不在迁移里，在 Go 的 db 客户端，且只被一个批量 worker 调用。
--   1. 下一站：go/orchestrator/internal/db/event_log.go :: SaveEventLog ｜ 跨边界字段变化：EventLog 结构体整体落库，seq 与 stream_id 原样带入。
--   2. 再往回追一层就是 streaming 管理器的落库队列：有界、满了丢、按事件类型分级告警——那里才是「事件表能不能信」的真正答案。
-- ══════════════════════════════════════════════════════════════════
COMMENT ON COLUMN event_logs.stream_id IS 'Redis stream message ID for correlation';

-- Prevent duplicate timeline inserts when seq (Temporal event id) is present
-- ══════════════════════════════════════════════════════════════════
-- [CH22][!避坑] 写事件表这条路上没有事务、没有重试，靠的是数据库约束吸收重复，而不是消费者自觉。
--   1. 触发条件很常见：每个在线客户端各起一条读循环，同一条事件会被多个订阅者各入队一次，一次事件写 N 遍是常态。
--   2. 这个部分唯一索引把「同一 workflow、同一类型、同一 seq」钉成一行，重复插入直接冲突丢弃；WHERE 不是为了给空值豁免——唯一索引里 NULL 本来就互不相等——而是让索引只收带 seq 的行：无 seq 的事件占多数、又永远不可能冲突，收进去只是白白撑大索引、拖慢写入。
--   3. 避开的是历史时间线里同一条消息出现多次——这类问题在单客户端测试时永远看不到，一上多标签页或断线重连就出现，且用户会以为系统重复执行了任务。
-- ══════════════════════════════════════════════════════════════════
CREATE UNIQUE INDEX IF NOT EXISTS uq_event_logs_wf_type_seq
  ON event_logs (workflow_id, type, seq)
  WHERE seq IS NOT NULL;
