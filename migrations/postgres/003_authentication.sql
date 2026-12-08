-- Shannon Authentication System Migration
-- Version: 003
-- Description: Adds user authentication, API keys, and multi-tenancy support

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "pgcrypto"; -- For gen_random_uuid()

-- Create authentication schema
-- ══════════════════════════════════════════════════════════════════
-- [CH26][导读] 这个迁移是本章数据层隔离的全部依据：租户怎么建、哪些表带租户、带的强度有多大。
--   1. 角色：新建一个独立 schema 放认证相关的表，同时把租户列补到两张已有的业务表上。
--   2. 必看：租户表上哪些字段是配额、认证表上的租户约束有多强、以及给业务表加列时用了什么约束。
--   3. 可跳过：默认租户与默认管理员的种子数据、updated_at 触发器、以及最后的授权语句，它们只影响初始化。
--   4. 上下游：上游是认证服务的建租户与建用户逻辑，下游是所有按 tenant_id 过滤的查询与写入。
-- ══════════════════════════════════════════════════════════════════
CREATE SCHEMA IF NOT EXISTS auth;

-- Multi-tenancy support
-- ══════════════════════════════════════════════════════════════════
-- [CH26][★核心] 租户表不只是一个 ID 映射，它同时是套餐、额度与限流档位的唯一存放处——隔离的「策略」全在这一行定义里。
--   1. 字段分成两组：plan 与两个限额列是给运行时读的，monthly_token_usage 是给统计读的；前者决定每一次请求怎么被对待，后者只在报表里出现。
--   2. 收益是把配额集中在一个地方，加套餐只要加一行数据；代价是运行时每次要拿额度都得回查这张表，于是代码里出现了大量「查不到就用默认值」的兜底，而这正是配额失守的入口。
--   3. 状态归属：这是持久层，重启不丢；但它只记录「允许多少」，不记录「已经花了多少」的实时扣减，用量的真实来源在别处，两边没有事务关联。
-- ══════════════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS auth.tenants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    slug VARCHAR(100) UNIQUE NOT NULL,
    plan VARCHAR(50) DEFAULT 'free', -- free, pro, enterprise
    token_limit INTEGER DEFAULT 10000,
    monthly_token_usage INTEGER DEFAULT 0,
    rate_limit_per_hour INTEGER DEFAULT 1000,
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'::jsonb
);

-- Core user management
CREATE TABLE IF NOT EXISTS auth.users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email VARCHAR(255) UNIQUE NOT NULL,
    username VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    full_name VARCHAR(255),
    -- ══════════════════════════════════════════════════════════════════
    -- [CH26][!避坑] 同一个概念在这份 schema 里有两种强度：认证自己的表是「非空 + 外键 + 级联删除」，业务表只是一个可空 UUID。
    --   1. 前者的好处是数据不可能悬空：租户一删，用户与密钥跟着走；想插一个不存在的租户会被数据库直接拒绝。
    --   2. 后者意味着业务行可以在没有租户的情况下存在，也可以指向一个已经不存在的租户；这类脏数据不会报错，只会在某次按租户统计时凭空少一批。
    --   3. 值得带走的是这个对照本身：约束加在认证表上是因为那里是写入的唯一入口，业务表则长期有多条写入路径——所以「弱约束」往往不是设计选择，而是多人协作下的默认结果。
    -- ══════════════════════════════════════════════════════════════════
    tenant_id UUID NOT NULL REFERENCES auth.tenants(id) ON DELETE CASCADE,
    role VARCHAR(50) DEFAULT 'user', -- user, admin, owner
    is_active BOOLEAN DEFAULT true,
    is_verified BOOLEAN DEFAULT false,
    email_verified_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    last_login TIMESTAMP,
    metadata JSONB DEFAULT '{}'::jsonb
);

-- API Keys for programmatic access
CREATE TABLE IF NOT EXISTS auth.api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    key_hash VARCHAR(255) UNIQUE NOT NULL, -- Store hashed version
    key_prefix VARCHAR(20) NOT NULL, -- First 8 chars for identification
    user_id UUID REFERENCES auth.users(id) ON DELETE CASCADE,
    tenant_id UUID NOT NULL REFERENCES auth.tenants(id) ON DELETE CASCADE,
    name VARCHAR(100) NOT NULL,
    description TEXT,
    scopes TEXT[] DEFAULT ARRAY['workflows:read', 'workflows:write', 'agents:execute'],
    rate_limit_per_hour INTEGER DEFAULT 1000,
    last_used TIMESTAMP,
    expires_at TIMESTAMP,
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'::jsonb
);

-- JWT refresh tokens for revocation
CREATE TABLE IF NOT EXISTS auth.refresh_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    token_hash VARCHAR(255) UNIQUE NOT NULL,
    user_id UUID REFERENCES auth.users(id) ON DELETE CASCADE,
    tenant_id UUID NOT NULL REFERENCES auth.tenants(id) ON DELETE CASCADE,
    expires_at TIMESTAMP NOT NULL,
    revoked BOOLEAN DEFAULT false,
    revoked_at TIMESTAMP,
    ip_address INET,
    user_agent TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Audit log for security events
CREATE TABLE IF NOT EXISTS auth.audit_logs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type VARCHAR(100) NOT NULL, -- login, logout, api_key_created, permission_changed, etc.
    user_id UUID REFERENCES auth.users(id) ON DELETE SET NULL,
    tenant_id UUID REFERENCES auth.tenants(id) ON DELETE SET NULL,
    ip_address INET,
    user_agent TEXT,
    details JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Update existing tables to include tenant_id
-- ══════════════════════════════════════════════════════════════════
-- [CH26][★核心] 这一行定义了本仓的隔离级别：行级、共享库、共享 schema，靠一列 UUID 区分租户——不是分库，也不是一租户一 schema。
--   1. 收益是运维成本最低：加一个租户只是多几行数据，备份、迁移、连接池全都只有一份；对中小规模来说这是正确的第一选择。
--   2. 代价是隔离强度完全取决于每条 SQL 都记得带上这个条件：漏一处就是跨租户读，而数据库本身不会拦你。
--   3. 关键细节是这一列可空、无外键、也没有默认值回填：历史行会保持 NULL，而 NULL 既不属于任何租户，也不会被任何等值过滤命中——它在统计里消失，在隔离上不能算保护。
-- ══════════════════════════════════════════════════════════════════
ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS tenant_id UUID;
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS tenant_id UUID;

-- Create indexes for performance
CREATE INDEX IF NOT EXISTS idx_users_tenant_id ON auth.users(tenant_id);
CREATE INDEX IF NOT EXISTS idx_users_email ON auth.users(email);
CREATE INDEX IF NOT EXISTS idx_api_keys_tenant_id ON auth.api_keys(tenant_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_key_prefix ON auth.api_keys(key_prefix);
CREATE INDEX IF NOT EXISTS idx_refresh_tokens_user_id ON auth.refresh_tokens(user_id);
CREATE INDEX IF NOT EXISTS idx_refresh_tokens_token_hash ON auth.refresh_tokens(token_hash);
CREATE INDEX IF NOT EXISTS idx_audit_logs_user_id ON auth.audit_logs(user_id);
CREATE INDEX IF NOT EXISTS idx_audit_logs_tenant_id ON auth.audit_logs(tenant_id);
CREATE INDEX IF NOT EXISTS idx_audit_logs_event_type ON auth.audit_logs(event_type);
CREATE INDEX IF NOT EXISTS idx_audit_logs_created_at ON auth.audit_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_task_executions_tenant_id ON task_executions(tenant_id);
CREATE INDEX IF NOT EXISTS idx_sessions_tenant_id ON sessions(tenant_id);

-- Default tenant for development
-- ══════════════════════════════════════════════════════════════════
-- [CH26][跳过] 此处到文件末尾是默认租户、默认管理员与触发器，属于初始化数据，阅读时直接跳过。
--   1. 唯一值得记的一点：默认租户 ID 是一串全零的固定 UUID，而开发模式的兜底身份也用它——这让「忘记配认证」与「正常开发」在数据上完全无法区分。
--   2. 跳过它们不影响理解隔离模型；真正决定运行时行为的是上面那张租户表与两个补列语句。
-- ══════════════════════════════════════════════════════════════════
INSERT INTO auth.tenants (id, name, slug, plan, token_limit, rate_limit_per_hour) 
VALUES ('00000000-0000-0000-0000-000000000001', 'Development', 'dev', 'free', 1000000, 10000)
ON CONFLICT (slug) DO NOTHING;

-- Default admin user (password: changeme123!)
-- Note: In production, this should be created via secure CLI tool
INSERT INTO auth.users (
    id, 
    email, 
    username, 
    password_hash, 
    full_name, 
    tenant_id,
    role,
    is_active,
    is_verified
) VALUES (
    '00000000-0000-0000-0000-000000000002',
    'admin@localhost',
    'admin',
    '$2a$10$YKqPuFGEs.8EEQgRXzPKPuHj9vJHGNFtWwYoI6QQHBwUJ7cRwMkYG', -- bcrypt hash of "changeme123!"
    'Shannon Admin',
    '00000000-0000-0000-0000-000000000001',
    'owner',
    true,
    true
) ON CONFLICT (email) DO NOTHING;

-- Create trigger to update updated_at timestamp
CREATE OR REPLACE FUNCTION auth.update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_tenants_updated_at BEFORE UPDATE ON auth.tenants
    FOR EACH ROW EXECUTE FUNCTION auth.update_updated_at_column();

CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON auth.users
    FOR EACH ROW EXECUTE FUNCTION auth.update_updated_at_column();

-- Grant necessary permissions
-- ══════════════════════════════════════════════════════════════════
-- [CH26][→下一站] 表结构看完了，去看写入侧：租户列是由 Go 的持久化层填的，而它对空值有一套自己的处理。
--   1. 下一站：go/orchestrator/internal/db/task_writer.go :: SaveTaskExecution ｜ 跨边界字段变化：字符串租户 ID → 可空 UUID（空串转 NULL）。
--   2. 观察点：写侧用合并语义更新，租户为空时保留旧值而不是覆盖成 NULL——这是对可空列的一种补偿，但它只保护更新，不保护首次插入。
-- ══════════════════════════════════════════════════════════════════
GRANT USAGE ON SCHEMA auth TO shannon;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA auth TO shannon;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA auth TO shannon;