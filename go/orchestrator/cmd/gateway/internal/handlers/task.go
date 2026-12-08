/*
[CH05][导读] 全章唯一让技能真正生效的地方，藏在一个普通的 context 拼装函数里——它不改流程、不选工具，只写一个字符串和一个 role。
 1. 角色：把请求里顶层的 skill 名字翻成三件上下文事实（system_prompt、role、budget_max），顺带做 enabled 与 dangerous 两道准入；文件其余部分全是 model、provider、research 的注入与校验。
 2. 必看：applyTaskContextAndLabels（技能块只占 241–332 行：Get 认 name 与 name@version 两种键，未命中 400、disabled 400、dangerous 要求 admin/owner 或 skills:dangerous scope 否则 403，通过后把正文整篇写进 system_prompt）；SubmitTask 与 SubmitTaskAndGetStreamURL（两个入口都调同一个函数，同步与流式共用这段技能逻辑，不存在只覆盖一半的情况）；NewTaskHandler（registry 允许传 nil，此时条件里的 h.skills != nil 直接短路——带 skill 的请求不报错，只是技能被静默忽略）。
 3. 可跳过：从 `Validate and inject model_tier` 到函数末尾——model_tier、model_override、provider_override、research_strategy 的校验与 disable_ai 冲突检查，跟技能没有一行关系。
 4. 上下游：上游 registry.go::Get（main.go 把同一 registry 注入进来）→ 本文件 → 下游 python/llm-service/api/agent.py::agent_query（context 经 gRPC 与 Rust 透传后落到 system 消息）。
*/
/*
[CH07][导读] 上下文工程的第一段不在模型侧，而在网关：请求一进来，附件被换成 Redis 引用，散装字段被塞进一个 context map，然后整包交给 gRPC。
 1. 角色：SubmitTask 是唯一入口，它做三件与上下文有关的事——把 base64 附件外置到 Redis、把 model_tier 与 max_iterations 等顶层字段合并进 ctxMap、按 40 MB 上限收口请求体。
 2. 必看：extractAndStoreContextAttachments（1653 行的 TTL、1694 行的解码、1705 行的 25 MB 总量闸、1732 行的类型闸）；applyTaskContextAndLabels 里的 model_tier 覆盖（336）；structpb 转换（454）。
 3. 可跳过：max_iterations 与 max_concurrent_agents 的范围校验，它们只决定 400，不改变上下文内容。
 4. 上下游：上游是 HTTP 客户端与 auth 中间件；下游是 server/service.go 的 SubmitTask，再往后进 Temporal。
*/
package handlers

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/attachments"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	commonpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/common"
	orchpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/orchestrator"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/session"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/skills"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"gopkg.in/yaml.v3"
)

// ErrWorkspaceQuotaExceeded is returned when tenant workspace quota is exceeded
// ErrWorkspaceQuotaExceeded 表示 tenant 的 workspace 配额已超限。
/*
[CH23][导读] 网关这一层没有 token 预算，只有 workspace 的存储配额；这个错误值是它唯一与「配额」有关的声明。
 1. 角色：网关做鉴权、会话补全、附件外置，然后把请求转发；token 额度它既不算也不拦。
 2. 必看：这个错误值声明之后有没有真正用于准入，以及配额检查在提交路径上的位置。
 3. 可跳过：workspace 配额的具体算法（按活跃会话数估算存储），它和 token 用量无关。
 4. 上下游：上游是 HTTP 请求，下游是 gRPC 提交；预算拦截发生在更下游的 workflow 里，网关只把下游错误码翻译成 HTTP 状态。
*/
var ErrWorkspaceQuotaExceeded = errors.New("workspace quota exceeded")

// TaskHandler handles task-related HTTP requests
// TaskHandler 处理与 task 相关的 HTTP 请求。
type TaskHandler struct {
	orchClient orchpb.OrchestratorServiceClient
	db         *sqlx.DB
	redis      *redis.Client
	skills     *skills.SkillRegistry
	logger     *zap.Logger
	sessionMgr *session.Manager // For persisting HITL messages to session history 注：用于把 HITL 消息持久化到 session history
}

// ResearchStrategiesConfig represents research strategy presets loaded from YAML
// ResearchStrategiesConfig 表示从 YAML 加载的 research strategy preset。
type ResearchStrategiesConfig struct {
	Strategies map[string]struct {
		MaxIterations            int    `yaml:"max_iterations"` // deprecated 注：已废弃
		VerificationEnabled      bool   `yaml:"verification_enabled"`
		MaxConcurrentAgents      int    `yaml:"max_concurrent_agents"`
		ReactMaxIterations       int    `yaml:"react_max_iterations"`
		BudgetAgentMin           int    `yaml:"budget_agent_min"`
		GapFillingEnabled        bool   `yaml:"gap_filling_enabled"`
		GapFillingMaxGaps        int    `yaml:"gap_filling_max_gaps"`
		GapFillingMaxIterations  int    `yaml:"gap_filling_max_iterations"`
		GapFillingCheckCitations bool   `yaml:"gap_filling_check_citations"`
		AgentModelTier           string `yaml:"agent_model_tier"`           // small/medium/large for agent execution 注：agent 执行时使用的 small/medium/large 档位
		IterativeMaxIterations   int    `yaml:"iterative_max_iterations"`   // coverage evaluation iterations (1-5) 注：覆盖率评估的迭代次数（1-5）
		IterativeResearchEnabled *bool  `yaml:"iterative_research_enabled"` // DR 2.0 iterative loop (nil = use default true) 注：DR 2.0 迭代循环（nil 表示使用默认值 true）
	} `yaml:"strategies"`
}

// researchStrategiesPtr holds the latest parsed config, atomically swapped by
// a background goroutine every 30 seconds. Readers call loadResearchStrategies()
// which is a simple atomic load — no lock, no I/O on the hot path.
// researchStrategiesPtr 保存最新解析结果，由后台 goroutine 每 30 秒原子替换；
// 读取方调用 loadResearchStrategies()，热路径上只有一次原子读，无锁、无 I/O。
var researchStrategiesPtr atomic.Pointer[ResearchStrategiesConfig]

func init() {
	// Eagerly load once at startup so the first request is never empty.
	// 启动时先加载一次，保证首个 request 不会拿到空配置。
	if cfg := readResearchStrategiesFromDisk(); cfg != nil {
		researchStrategiesPtr.Store(cfg)
	} else {
		log.Printf("[warn] research_strategies.yaml not found at startup; strategy presets disabled")
	}

	// Background reloader — picks up YAML changes without Gateway restart.
	// 后台重载：无需重启 Gateway 即可感知 YAML 变更。
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if cfg := readResearchStrategiesFromDisk(); cfg != nil {
				researchStrategiesPtr.Store(cfg)
			}
		}
	}()
}

// readResearchStrategiesFromDisk tries the standard candidate paths and returns
// the parsed config, or nil on any error.
// NOTE: Uses stdlib log (not zap) because this runs from init() before zap is configured.
// readResearchStrategiesFromDisk 依次尝试标准候选路径，成功则返回解析后的配置，任何错误都返回 nil。
// 注意：这里用标准库 log 而非 zap，因为它在 init() 中执行，此时 zap 尚未配置。
func readResearchStrategiesFromDisk() *ResearchStrategiesConfig {
	candidates := []string{"config/research_strategies.yaml", "/app/config/research_strategies.yaml"}
	for _, p := range candidates {
		if _, statErr := os.Stat(p); statErr != nil {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			log.Printf("[warn] failed to read %s: %v", p, err)
			continue
		}
		var cfg ResearchStrategiesConfig
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			log.Printf("[warn] failed to parse %s: %v", p, err)
			continue
		}
		return &cfg
	}
	return nil
}

// loadResearchStrategies returns the latest cached config (lock-free).
// loadResearchStrategies 返回最新 cache 的配置（无锁读取）。
func loadResearchStrategies() (*ResearchStrategiesConfig, error) {
	cfg := researchStrategiesPtr.Load()
	if cfg == nil {
		return nil, fmt.Errorf("research_strategies.yaml not loaded")
	}
	return cfg, nil
}

// applyStrategyPreset seeds ctxMap with preset defaults when absent
// applyStrategyPreset 在 ctxMap 缺少对应键时，用 preset 的默认值填充。
func applyStrategyPreset(ctxMap map[string]any, strategy string) {
	s := strings.ToLower(strings.TrimSpace(strategy))
	if s == "" {
		return
	}
	cfg, err := loadResearchStrategies()
	if err != nil || cfg == nil || cfg.Strategies == nil {
		return
	}
	preset, ok := cfg.Strategies[s]
	if !ok {
		return
	}
	// Seed react_max_iterations (independent of deprecated max_iterations)
	// 填充 react_max_iterations（与已废弃的 max_iterations 相互独立）。
	if _, ok := ctxMap["react_max_iterations"]; !ok && preset.ReactMaxIterations >= 1 && preset.ReactMaxIterations <= 10 {
		ctxMap["react_max_iterations"] = preset.ReactMaxIterations
	}
	// Seed max_concurrent_agents
	// 填充 max_concurrent_agents。
	if _, ok := ctxMap["max_concurrent_agents"]; !ok && preset.MaxConcurrentAgents >= 1 && preset.MaxConcurrentAgents <= 20 {
		ctxMap["max_concurrent_agents"] = preset.MaxConcurrentAgents
	}
	// Seed budget_agent_min (minimum per-agent token budget)
	// 填充 budget_agent_min（每个 agent 的最小 token budget）。
	if _, ok := ctxMap["budget_agent_min"]; !ok && preset.BudgetAgentMin > 0 {
		ctxMap["budget_agent_min"] = preset.BudgetAgentMin
	}
	// Seed enable_verification
	// 填充 enable_verification。
	if _, ok := ctxMap["enable_verification"]; !ok {
		ctxMap["enable_verification"] = preset.VerificationEnabled
	}
	// Seed gap filling settings (always apply, not gated by max_iterations)
	// 填充 gap filling 相关设置：始终生效，不受 max_iterations 控制。
	if _, ok := ctxMap["gap_filling_enabled"]; !ok {
		ctxMap["gap_filling_enabled"] = preset.GapFillingEnabled
	}
	if _, ok := ctxMap["gap_filling_max_gaps"]; !ok && preset.GapFillingMaxGaps > 0 {
		ctxMap["gap_filling_max_gaps"] = preset.GapFillingMaxGaps
	}
	if _, ok := ctxMap["gap_filling_max_iterations"]; !ok && preset.GapFillingMaxIterations > 0 {
		ctxMap["gap_filling_max_iterations"] = preset.GapFillingMaxIterations
	}
	if _, ok := ctxMap["gap_filling_check_citations"]; !ok {
		ctxMap["gap_filling_check_citations"] = preset.GapFillingCheckCitations
	}
	// Seed model_tier from agent_model_tier (only if not already set by user)
	// 由 agent_model_tier 填充 model_tier（仅当用户未显式设置时）。
	if _, ok := ctxMap["model_tier"]; !ok && preset.AgentModelTier != "" {
		ctxMap["model_tier"] = preset.AgentModelTier
	}
	// Seed iterative_research_enabled (DR 2.0 iterative loop; only seed when explicitly configured)
	// 填充 iterative_research_enabled（DR 2.0 的迭代循环；仅在配置显式给出时才填充）。
	if _, ok := ctxMap["iterative_research_enabled"]; !ok && preset.IterativeResearchEnabled != nil {
		ctxMap["iterative_research_enabled"] = *preset.IterativeResearchEnabled
	}
	// Seed iterative_max_iterations for coverage evaluation loop (1-5)
	// 为覆盖率评估循环填充 iterative_max_iterations（取值 1-5）。
	if _, ok := ctxMap["iterative_max_iterations"]; !ok && preset.IterativeMaxIterations >= 1 && preset.IterativeMaxIterations <= 5 {
		ctxMap["iterative_max_iterations"] = preset.IterativeMaxIterations
	}
}

// applyTaskContextAndLabels normalizes and validates task context and mode, then
// applies them to the gRPC request. Returns false if a validation error response
// has already been sent to the client.
// applyTaskContextAndLabels 先规范化并校验 task context 与 mode，再写入 gRPC request；
// 若已向客户端返回校验错误则返回 false。
func (h *TaskHandler) applyTaskContextAndLabels(req *TaskRequest, grpcReq *orchpb.SubmitTaskRequest, w http.ResponseWriter, r *http.Request) bool {
	// Ensure context map exists so we can inject optional fields safely
	// 确保 context map 存在，以便安全注入可选字段。
	ctxMap := map[string]any{}
	if len(req.Context) > 0 {
		maps.Copy(ctxMap, req.Context)
	}

	// Normalize alias: context.template_name -> context.template (if not already set)
	// 别名归一化：context.template_name → context.template（仅在尚未设置时）。
	if _, ok := ctxMap["template"]; !ok {
		if v, ok2 := ctxMap["template_name"].(string); ok2 {
			if tv := strings.TrimSpace(v); tv != "" {
				ctxMap["template"] = tv
			}
		}
	}

	// Expand skill into context if specified
	// 若指定了 skill，则把它展开到 context 中。
	/*
		[CH05][★核心] 技能名是任务级参数：一次查表、两道闸门、四件写入——全部判定发生在创建 workflow 之前。
		 1. 两种命名空间：req.Skill 是顶层字符串，`name` 命中 latest 别名、`name@version` 命中事实键——同一个 map 两种查法，`@version` 能钉住旧版本，`name` 永远跟着 latest 走；选版因此发生在请求时刻而不是加载时刻。
		 2. 顺序即语义：Get 未命中 400 → enabled=false 400 → dangerous 403，三道判定同步做完；因此把技能改成 disabled 只影响之后的提交，已在 workflow 里的任务仍带着当时注入的正文。
		 3. 安全门读的是 authMiddleware 写进 request context 的 UserContext（role 与 scopes），不是技能文件的自述——技能无法自我提权；反过来 admin/owner 调用任何 dangerous 技能都不再经第二道审核，只留一行 Warn 日志。
		 4. 落点：四件写入全落在 ctxMap 一个 map 上（system_prompt、role、skill/skill_version、budget_max），转 proto Struct 后 gateway 不再持有引用；h.skills 为 nil 时整个 if 短路，带 skill 的请求照跑但什么都不注入。
	*/
	if skillName := strings.TrimSpace(req.Skill); skillName != "" && h.skills != nil {
		entry, ok := h.skills.Get(skillName)
		if !ok {
			h.sendError(w, fmt.Sprintf("Unknown skill: %s", skillName), http.StatusBadRequest)
			return false
		}
		skill := entry.Skill

		// Check if skill is enabled
		// 检查该 skill 是否已启用。
		if !skill.Enabled {
			h.sendError(w, fmt.Sprintf("Skill %s is disabled", skillName), http.StatusBadRequest)
			return false
		}

		// SECURITY: Check authorization for dangerous skills
		// Dangerous skills require admin/owner role OR explicit skills:dangerous scope
		// 安全：校验危险 skill 的授权——需要 admin/owner 角色，或显式拥有 skills:dangerous scope。
		if skill.Dangerous {
			// Get userCtx from request context (already validated in SubmitTask)
			// 从 request context 中取 userCtx（在 SubmitTask 中已校验）。
			userCtx, _ := r.Context().Value(auth.UserContextKey).(*auth.UserContext)
			authorized := false
			if userCtx != nil {
				// Admin and owner roles can use dangerous skills
				// admin 与 owner 角色可以使用危险 skill。
				if userCtx.Role == auth.RoleAdmin || userCtx.Role == auth.RoleOwner {
					authorized = true
				}
				// Check for explicit skills:dangerous scope
				// 检查是否显式拥有 skills:dangerous scope。
				if slices.Contains(userCtx.Scopes, auth.ScopeSkillsDangerous) {
					authorized = true
				}
			}
			if !authorized {
				h.sendError(w, fmt.Sprintf("Skill %s is marked dangerous and requires admin/owner role or skills:dangerous scope", skillName), http.StatusForbidden)
				return false
			}
			h.logger.Warn("Dangerous skill invoked",
				zap.String("skill", skill.Name),
				zap.String("version", skill.Version),
				zap.String("user_id", userCtx.UserID.String()),
				zap.String("role", userCtx.Role),
			)
		}

		// Skill content becomes the system prompt override
		// skill 内容会作为 system prompt 的覆盖值。
		/*
			[CH05][★核心] 注入方式是把技能正文整体写成 system_prompt，模型的系统提示被整段替换——不是追加，不是工具，而是一次 prompt 覆盖。
			 1. 跨层链路：ctxMap 进 SubmitTaskRequest.context 的 Struct，service.go:726 用 AsMap 取出，进 workflow 的 TaskInput.Context，activities/agent.go:1349 的 validateContext 清洗并截断超长字符串，转 structpb 后由 Rust 的 llm_client 原样透传，最后由 agent.py:1295 优先取这个键，压过 role preset。
			 2. 语义后果：技能的 markdown 正文（含标题、列表、示例）就是系统提示；role preset 的 system_prompt 被完全丢弃，但 role 本身仍决定工具白名单——于是「说话的人」与「能用的工具」来自两个不同的声明。
			 3. 限制：只有 /agent/query 这条路径读它；swarm 走 /agent/loop，build_agent_messages 从 role 重新拼 prompt，从不读 context 里的 system_prompt，技能在 swarm 下静默失效。
			 4. 对比：Anthropic Agent Skills 是把 SKILL.md 正文作为「技能激活时的上下文片段」插入，保留系统提示与工具定义；这里是单字段覆盖，没有任何叠加机制。
		*/
		ctxMap["system_prompt"] = skill.Content

		// If skill declares a role, set it (bypasses decomposition)
		// 若 skill 声明了 role，则直接设置（跳过 task 分解）。
		if skill.RequiresRole != "" {
			ctxMap["role"] = skill.RequiresRole
		}

		// Echo skill metadata into context for observability
		// 把 skill metadata 回写进 context，便于观测。
		ctxMap["skill"] = skill.Name
		ctxMap["skill_version"] = skill.Version

		// Apply budget_max if specified and not already set
		// 若指定了 budget_max 且尚未设置，则应用它。
		/*
			[CH05][!坑点] budget_max 与 requires_tools 都是「写了但没人读」：一个进 context 后无人消费，一个只被 JSON 回显。
			 1. budget_max：这里写 ctxMap 的 budget_max，但全仓读取的是 token_budget（activities/agent.go:696）与 budget_agent_max（策略层），budget_max 没有任何读者。
			 2. requires_tools：只在 List/ListByCategory 的 Summary 投影（registry.go:189、243）与版本端点（skills.go:123）回显；工具授权走的是 role → roles.AllowedTools → AvailableTools 这条 CH03 的名字白名单，全仓没有一行拿它求交集。
			 3. 具体矛盾：test-driven-dev.md 声明 requires_tools 含 file_write、requires_role 为 generalist，而 generalist 的白名单是 file_read/file_list/bash/web_search——技能正文教模型用 file_write，平台却不给这个工具。
			 4. 业界对照：Anthropic Agent Skills 的 allowed-tools frontmatter 在激活技能时收窄可用工具集，是授权声明而不是注释；这里既没有该字段，也没有任何代码读 requires_tools 去做交集。
			 5. 规避：要么在提交时把 requires_tools 与 role 白名单求交集写进 SuggestedTools，要么删掉这个字段，别让技能作者误以为声明即生效。
		*/
		if skill.BudgetMax > 0 {
			if _, exists := ctxMap["budget_max"]; !exists {
				ctxMap["budget_max"] = skill.BudgetMax
			}
		}

		h.logger.Info("Applied skill to task",
			zap.String("skill", skill.Name),
			zap.String("version", skill.Version),
			zap.String("role", skill.RequiresRole),
			zap.Bool("dangerous", skill.Dangerous),
		)
	}

	// Validate and inject model_tier from top-level (top-level wins)
	// 校验并写入顶层的 model_tier（顶层优先）。
	/*
		[CH07][★核心] 顶层 model_tier 覆盖 context 里的同名键，这是「顶层赢」在上下文里的唯一实现，也是模型档位进入 prompt 预算的起点。
		 1. 顺序：preset 先按 agent_model_tier 补一个默认值（194 行，只在缺失时写），随后顶层字段到这里无条件覆盖；同一个请求里 preset 说 small、顶层说 large，最后生效的是 large。
		 2. 变形：字符串先转小写再 trim，只认 small/medium/large，其它值直接 400；这个值进 ctxMap 后经 structpb 变成 proto 值，到 Python 再映射成档位枚举，决定用哪个窗口常量与哪张价目表。
		 3. 后果：档位不只选模型，它还决定 GetModelWindowSize 的返回值（8k/32k/128k），进而决定压缩阈值与目标大小；填 small 的任务在 6k token 就被判定该压缩。
		 4. 缺口：这里不接受 xlarge，而窗口表里认 xlarge——从 HTTP 进不来，只有内部代码能传，两处枚举已经对不上。
	*/
	if mt := strings.TrimSpace(strings.ToLower(req.ModelTier)); mt != "" {
		switch mt {
		case "small", "medium", "large":
			ctxMap["model_tier"] = mt
			h.logger.Debug("Applied top-level model_tier override", zap.String("model_tier", mt))
		default:
			h.sendError(w, "Invalid model_tier (allowed: small, medium, large)", http.StatusBadRequest)
			return false
		}
	}

	// Inject top-level model_override when provided
	// 提供顶层 model_override 时写入 context。
	if mo := strings.TrimSpace(req.ModelOverride); mo != "" {
		ctxMap["model_override"] = mo
		h.logger.Debug("Applied top-level model_override", zap.String("model_override", mo))
	}

	// Inject top-level provider_override when provided
	// 提供顶层 provider_override 时写入 context。
	if po := strings.TrimSpace(strings.ToLower(req.ProviderOverride)); po != "" {
		// Validate provider exists
		// 校验该 provider 是否存在。
		validProviders := []string{"openai", "anthropic", "google", "groq", "xai", "deepseek", "qwen", "zai", "kimi", "minimax", "ollama", "mistral", "cohere"}
		isValid := slices.Contains(validProviders, po)
		if !isValid {
			h.sendError(w, fmt.Sprintf("Invalid provider_override: %s (allowed: %s)", po, strings.Join(validProviders, ", ")), http.StatusBadRequest)
			return false
		}
		ctxMap["provider_override"] = po
		h.logger.Debug("Applied top-level provider_override", zap.String("provider_override", po))
	}

	// Map research strategy controls into context
	// 把 research strategy 相关控制项映射到 context 中。
	if rs := strings.TrimSpace(strings.ToLower(req.ResearchStrategy)); rs != "" {
		switch rs {
		case "quick", "standard", "deep", "academic":
			ctxMap["research_strategy"] = rs
		default:
			h.sendError(w, "Invalid research_strategy (allowed: quick, standard, deep, academic)", http.StatusBadRequest)
			return false
		}
	}
	if req.MaxIterations != nil {
		if *req.MaxIterations <= 0 || *req.MaxIterations > 50 {
			h.sendError(w, "max_iterations out of range (1..50)", http.StatusBadRequest)
			return false
		}
		ctxMap["max_iterations"] = *req.MaxIterations
	}
	if req.MaxConcurrentAgents != nil {
		if *req.MaxConcurrentAgents <= 0 || *req.MaxConcurrentAgents > 20 {
			h.sendError(w, "max_concurrent_agents out of range (1..20)", http.StatusBadRequest)
			return false
		}
		ctxMap["max_concurrent_agents"] = *req.MaxConcurrentAgents
	}
	if req.EnableVerification != nil {
		ctxMap["enable_verification"] = *req.EnableVerification
	}

	// Apply research strategy presets (seed defaults only when absent)
	// Default to "standard" for force_research when no strategy specified
	// 应用 research strategy preset（仅补缺失的默认值）；force_research 未指定 strategy 时默认用 standard。
	rs, rsOk := ctxMap["research_strategy"].(string)
	if !rsOk || strings.TrimSpace(rs) == "" {
		if forceResearch, _ := ctxMap["force_research"].(bool); forceResearch {
			rs = "standard"
			ctxMap["research_strategy"] = rs
		}
	}
	if strings.TrimSpace(rs) != "" {
		applyStrategyPreset(ctxMap, rs)
	}

	// Conflict validation: disable_ai=true cannot be combined with model controls
	// 冲突校验：disable_ai=true 时不能同时指定 model 相关控制项。
	var disableAI bool
	if v, exists := ctxMap["disable_ai"]; exists {
		switch t := v.(type) {
		case bool:
			disableAI = t
		case string:
			s := strings.TrimSpace(strings.ToLower(t))
			disableAI = s == "true" || s == "1" || s == "yes" || s == "y"
		case float64:
			disableAI = t != 0
		case int:
			disableAI = t != 0
		}
	}
	if disableAI {
		// top-level conflicts
		// 顶层字段冲突
		if req.ModelTier != "" || req.ModelOverride != "" || req.ProviderOverride != "" {
			h.sendError(w, "disable_ai=true conflicts with model_tier/model_override", http.StatusBadRequest)
			return false
		}
		// context conflicts
		// context 字段冲突
		if vt, ok := ctxMap["model_tier"].(string); ok && strings.TrimSpace(vt) != "" {
			h.sendError(w, "disable_ai=true conflicts with model_tier/model_override", http.StatusBadRequest)
			return false
		}
		if vo, ok := ctxMap["model_override"].(string); ok && strings.TrimSpace(vo) != "" {
			h.sendError(w, "disable_ai=true conflicts with model_tier/model_override", http.StatusBadRequest)
			return false
		}
		if vp, ok := ctxMap["provider_override"].(string); ok && strings.TrimSpace(vp) != "" {
			h.sendError(w, "disable_ai=true conflicts with model_tier/model_override", http.StatusBadRequest)
			return false
		}
	}

	// Add context if present
	// 存在 context 时附加到 request 上。
	if len(ctxMap) > 0 {
		/*
			[CH07][→下一站] 到这一行，context 已经是一个 proto Struct，网关再也不持有它的引用；后面所有的清洗都发生在 orchestrator 进程里。
			 1. 跨边界：map 转 proto 时数字统一变成 double，整数超过 2^53 会丢精度；只要有一个值无法转换（比如 nil 或 NaN），整包 context 被丢弃，代码只 Warn 一行，请求继续。
			 2. 下一站：go/orchestrator/internal/server/service.go::SubmitTask —— 它把 session 历史、压缩比例、primers 与 recents 一并塞进同一个 map，并在交给 Temporal 之前做一次 1.5 MB 的 payload 裁剪。
			 3. 再往后：go/orchestrator/internal/activities/agent.go::validateContext 才是真正会改写用户上下文的地方。
		*/
		st, err := structpb.NewStruct(ctxMap)
		if err != nil {
			h.logger.Warn("Failed to convert context to struct", zap.Error(err))
		} else {
			grpcReq.Context = st
		}
	}

	// Propagate optional mode via labels for routing (e.g., supervisor)
	// 把可选的 mode 通过 labels 传给下游用于路由（如 supervisor）。
	if m := strings.TrimSpace(strings.ToLower(req.Mode)); m != "" {
		switch m {
		case "simple", "standard", "complex", "supervisor":
			if grpcReq.Metadata.Labels == nil {
				grpcReq.Metadata.Labels = map[string]string{}
			}
			grpcReq.Metadata.Labels["mode"] = m
		default:
			h.sendError(w, "Invalid mode (allowed: simple, standard, complex, supervisor)", http.StatusBadRequest)
			return false
		}
	}

	return true
}

// NewTaskHandler creates a new task handler
// NewTaskHandler 创建一个新的 task handler。
/*
[CH20][导读] 构造函数最能说明这一层的定位：它拿到的是四个客户端加一个会话管理器，没有任何执行器、沙箱或模型凭据。
 1. 角色：HTTP 边缘层——鉴权、参数补全、附件外置、把请求翻成 gRPC，然后把控制权交出去。
 2. 必看：`SubmitTask`（唯一写路径）、`SubmitTaskAndGetStreamURL`（只回地址不回结果）、`GetTaskEvents`（读路径直连缓存）、`checkWorkspaceQuota`（本层唯一自己做的业务判断）。
 3. 可跳过：状态查询、取消、暂停这些转发型 handler，形状完全一样，看一个就够。
 4. 上下游：上游是浏览器与 SDK 的 HTTP；下游只有 orchestrator 的 gRPC 客户端与 Redis，它不直连任何执行面。
*/
func NewTaskHandler(
	orchClient orchpb.OrchestratorServiceClient,
	db *sqlx.DB,
	redis *redis.Client,
	skillRegistry *skills.SkillRegistry,
	logger *zap.Logger,
	sessionMgr *session.Manager,
) *TaskHandler {
	return &TaskHandler{
		orchClient: orchClient,
		db:         db,
		redis:      redis,
		skills:     skillRegistry,
		logger:     logger,
		sessionMgr: sessionMgr,
	}
}

// TaskRequest represents a task submission request
// TaskRequest 表示一次 task 提交 request。
type TaskRequest struct {
	Query     string         `json:"query"`
	SessionID string         `json:"session_id,omitempty"`
	Context   map[string]any `json:"context,omitempty"`
	// Optional execution mode hint (e.g., "supervisor").
	// Routed via metadata labels to orchestrator.
	// 可选的执行 mode 提示（如 supervisor），通过 metadata labels 交给 orchestrator 路由。
	Mode string `json:"mode,omitempty"`
	// Optional skill name to apply (expands into system_prompt + role).
	// Skills are markdown-based task definitions loaded from config/skills/.
	// 可选的 skill 名称（会展开为 system_prompt + role）；skill 是 Markdown 形式的 task 定义，从 config/skills/ 加载。
	/*
		[CH05][跳过] TaskRequest 的 skill 字段本身只是一行声明，行为全在上面那个 if 块里。
		 1. 唯一值得注意的是它是顶层字段而非 context 里的键——客户端必须知道这个约定，OpenAI 兼容端点并不透传它。
		 2. 读一眼字段名与 json tag 即可。
	*/
	Skill string `json:"skill,omitempty"`
	// Optional model tier hint; if provided, inject into context
	// so downstream services can honor it (small|medium|large).
	// 可选的 model tier 提示；提供后写入 context，供下游服务采用（small|medium|large）。
	ModelTier string `json:"model_tier,omitempty"`
	// Optional specific model override; if provided, inject into context
	// (e.g., "gpt-5-2025-08-07", "gpt-5-pro-2025-10-06", "claude-sonnet-4-5-20250929").
	// 可选的具体模型覆盖；提供后写入 context（如 "gpt-5-2025-08-07"、"gpt-5-pro-2025-10-06"、"claude-sonnet-4-5-20250929"）。
	ModelOverride    string `json:"model_override,omitempty"`
	ProviderOverride string `json:"provider_override,omitempty"`
	// Phase 6: Strategy presets (mapped into context)
	// Phase 6：strategy preset（映射到 context 中）。
	ResearchStrategy    string `json:"research_strategy,omitempty"`     // quick|standard|deep|academic 注：取值 quick|standard|deep|academic
	MaxIterations       *int   `json:"max_iterations,omitempty"`        // Optional override 注：可选覆盖值
	MaxConcurrentAgents *int   `json:"max_concurrent_agents,omitempty"` // Optional override 注：可选覆盖值
	EnableVerification  *bool  `json:"enable_verification,omitempty"`   // Optional flag 注：可选的开关
}

// TaskResponse represents a task submission response
// TaskResponse 表示一次 task 提交的 response。
/*
[CH05][→下一站] 下一站：python/llm-service/llm_service/api/agent.py :: agent_query | 跨边界字段变化：context["system_prompt"]（string）-> messages[0].role=system -> provider 请求
 1. 至此技能正文已经变成 context 里的一个字符串，接下来看它怎么落到 messages。
 2. 关注点：Python 侧完全不认识「skill」这个概念，它只认 system_prompt 这个键。
*/
type TaskResponse struct {
	TaskID    string    `json:"task_id"`
	Status    string    `json:"status"`
	Message   string    `json:"message,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// TaskStatusResponse represents a task status response
// TaskStatusResponse 表示 task 状态查询的 response。
type TaskStatusResponse struct {
	TaskID     string         `json:"task_id"`
	WorkflowID string         `json:"workflow_id,omitempty"` // Same as task_id, for clarity 注：与 task_id 相同，仅为清晰起见
	Status     string         `json:"status"`
	Result     string         `json:"result,omitempty"`   // Raw result from LLM (plain text or JSON) 注：LLM 返回的原始结果（纯文本或 JSON）
	Response   map[string]any `json:"response,omitempty"` // Parsed JSON (backward compatibility) 注：解析后的 JSON（向后兼容）
	Error      string         `json:"error,omitempty"`
	CreatedAt  time.Time      `json:"created_at"`
	UpdatedAt  time.Time      `json:"updated_at"`
	// Extra metadata to enable "reply" UX
	// 用于支撑 "reply" 交互的额外 metadata。
	Query     string         `json:"query,omitempty"`
	SessionID string         `json:"session_id,omitempty"`
	Mode      string         `json:"mode,omitempty"`
	Context   map[string]any `json:"context,omitempty"` // Task context (force_research, research_strategy, etc.) 注：task context（force_research、research_strategy 等）
	// Usage metadata
	// 用量 metadata。
	ModelUsed string         `json:"model_used,omitempty"`
	Provider  string         `json:"provider,omitempty"`
	Usage     map[string]any `json:"usage,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`         // Task metadata (citations, etc.) 注：task metadata（citations 等）
	Unified   map[string]any `json:"unified_response,omitempty"` // Structured unified response 注：结构化的 unified response
}

// ListTasksResponse represents the list tasks response
// ListTasksResponse 表示 task 列表查询的 response。
type ListTasksResponse struct {
	Tasks      []TaskSummary `json:"tasks"`
	TotalCount int32         `json:"total_count"`
}

// TaskSummary represents a single task in listing
// TaskSummary 表示列表中的单条 task。
type TaskSummary struct {
	TaskID          string         `json:"task_id"`
	Query           string         `json:"query,omitempty"`
	Status          string         `json:"status"`
	Mode            string         `json:"mode,omitempty"`
	CreatedAt       *time.Time     `json:"created_at,omitempty"`
	CompletedAt     *time.Time     `json:"completed_at,omitempty"`
	TotalTokenUsage map[string]any `json:"total_token_usage,omitempty"`
}

// SubmitTask handles POST /api/v1/tasks
// SubmitTask 处理 POST /api/v1/tasks。
/*
[CH16][导读] 这个函数是整条链的入口：一次 HTTP 提交在这里被补全、瘦身，然后交给 orchestrator。
 1. 角色：门卫加打包工。鉴权、限制体积、补会话 ID、把内联附件换成引用，然后只发七个字段过去。
 2. 必看：会话 ID 的补全、附件外置、gRPC 请求的字段清单、提交失败的错误映射。
 3. 可跳过：请求体校验与响应头拼装，纯样板。
 4. 上下游：上游是 HTTP 客户端；下游是 orchestrator 服务的 SubmitTask，之后才是 Temporal。
*/
func (h *TaskHandler) SubmitTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context from auth middleware
	// 从 auth middleware 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Limit request body size to accommodate multimodal payloads.
	// 限制 request 体大小，同时为多模态 payload 留出空间。
	r.Body = http.MaxBytesReader(w, r.Body, attachments.MaxMultimodalBodyBytes)

	// Parse request body
	// 解析 request body。
	var req TaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.sendError(w, fmt.Sprintf("Invalid request body: %v", err), http.StatusBadRequest)
		return
	}

	// Validate request — allow empty query when attachments are present
	// 校验 request——存在附件时允许 query 为空。
	hasAttachments := false
	if req.Context != nil {
		if atts, ok := req.Context["attachments"]; ok {
			if attList, ok := atts.([]any); ok && len(attList) > 0 {
				hasAttachments = true
			}
		}
	}
	if req.Query == "" && !hasAttachments {
		h.sendError(w, "Query is required", http.StatusBadRequest)
		return
	}
	if req.Query == "" && hasAttachments {
		req.Query = "[User sent file attachments]"
	}

	// Generate session ID if not provided
	// 未提供 session ID 时生成一个。
	if req.SessionID == "" {
		/*
			[CH16][★核心] 没带会话 ID 不是错误，而是当场生成一个：这样单次调用也能走完整条链，不必先建会话。
			 1. 代价是下游分不清「新会话」与「没传」——两种情况在这里变成同一个值，想做「续接失败要提示」的产品逻辑就失去依据。
			 2. 生成的值随响应头返回，客户端下一轮带上它就能续接；不带就永远是新的，服务端不会替你记住。
			 3. 状态：这个 ID 同时是 Redis 会话键、Postgres 会话主键、Temporal workflow ID 的来源，一处生成、三处使用。
		*/
		req.SessionID = uuid.New().String()
	}

	// Extract and store inline base64 attachments from context.attachments.
	// Replace raw data with lightweight Redis references before forwarding.
	// 从 context.attachments 中取出内联 base64 附件并存储，转发前把原始数据替换为轻量的 Redis 引用。
	/*
		[CH16][★核心] 附件在转发前必须离开请求体：内联的 base64 会被抽出来落进 Redis，原地换成一个轻量引用。
		 1. 原因是下游那一跳有硬上限，一张图就能把整个请求顶爆；换成引用之后，上下文里只留一个键，真正的内容按需再取。
		 2. 这一步是静默的：下游看到的是引用而不是数据，任何直接读附件字段的代码都会拿到一个字符串而不是内容。
		 3. 状态：内容在 Redis 有过期时间，引用进会话历史；过期之后历史里那条引用就指向空，不会报错。
	*/
	if err := h.extractAndStoreContextAttachments(ctx, req.SessionID, req.Context); err != nil {
		h.sendError(w, err.Error(), http.StatusBadRequest)
		return
	}

	// NOTE: Workspace quota check deferred to Phase 2.
	// Current count-based approach is too coarse - blocks all tasks, not just workspace-using ones.
	// 注意：workspace 配额检查推迟到 Phase 2；当前基于数量的做法过于粗糙，会拦住所有 task 而不只是使用 workspace 的 task。

	// Build gRPC request
	// 构造 gRPC request。
	/*
		[CH16][!避坑] 这一层只装七个字段：身份元数据、查询、上下文、自动与手动分解、会话上下文、审批开关。预算与模型档都不在这里。
		 1. 平时写网关容易顺手把业务参数加进 proto，结果是每加一个参数就要改三个服务；这里的口径是网关不解析业务语义，只做鉴权与转发。
		 2. 预算和模型档被塞进 context 这个自由映射里，所以它们没有 schema、没有校验，拼错键名不会报错，只会静默失效。
		 3. 代价：想加一个强类型参数，要么改 proto（跨语言契约），要么接受映射的隐式约定，没有中间选项。
	*/
	grpcReq := &orchpb.SubmitTaskRequest{
		Metadata: &commonpb.TaskMetadata{
			UserId:    userCtx.UserID.String(),
			TenantId:  userCtx.TenantID.String(),
			SessionId: req.SessionID,
			Labels:    map[string]string{},
		},
		Query: req.Query,
	}

	// Apply context, model controls, and mode labels
	// 应用 context、model 控制项与 mode labels。
	if !h.applyTaskContextAndLabels(&req, grpcReq, w, r) {
		return
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Submit task to orchestrator
	// 把 task 提交给 orchestrator。
	/*
		[CH16][★核心] 真正的交接点是这一行：HTTP 请求在这里结束，控制权交给 orchestrator 的 Temporal workflow，返回的只是任务标识而不是结果。
		 1. 所以网关是无状态的：提交成功后它不再持有任何东西，后续进度靠事件流与状态查询，进程重启不影响在跑的任务。
		 2. 失败语义在这一层被翻译一次：参数错、限流、内部错分成三种 HTTP 状态，调用方据此决定改请求还是重试。
		 3. 状态：任务一旦提交，归属就转移到 Temporal，网关只剩下一个 ID。
	*/
	/*
		[CH20][→下一站] 这一行是边缘层的终点：本地变量组装完毕，后面全部是网络与错误翻译，没有任何业务分支。
		 1. 传出去的东西已经被瘦身过——附件变引用、会话补齐、上下文压成一个结构体，网关不再持有原始请求。
		 2. 从这里开始失败只有三种归宿：参数错、配额耗尽、其余；三种对应三种 HTTP 状态，客户端据此决定改请求还是退避。
		 3. 下一站：go/orchestrator/internal/server/service.go :: SubmitTask | 跨边界字段变化：SubmitTaskRequest（七个字段 + 一个 context 结构体）-> TaskInput（补上历史、持久上下文、策略与队列），再变成 Temporal 的 workflow 输入。
	*/
	resp, err := h.orchClient.SubmitTask(ctx, grpcReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.InvalidArgument:
				h.sendError(w, st.Message(), http.StatusBadRequest)
			/*
				[CH16][!避坑] 交接失败必须让调用方看出「该改请求」还是「该重试」：参数错误映射成四百，配额耗尽映射成四百二十九，其余一律五百。
				 1. 平时写网关容易把所有下游错误都包成五百，客户端只能盲目重试，于是限流期间流量越重试越大。
				 2. 这段把配额耗尽单独拎出来，客户端看到四百二十九就知道要退避；参数错误看到四百就知道重试没用。
				 3. 代价是映射表是手写的，下游新增一个错误码不会自动出现在这里，默认落进五百。
			*/
			case codes.ResourceExhausted:
				h.sendError(w, "Rate limit exceeded", http.StatusTooManyRequests)
			default:
				h.sendError(w, fmt.Sprintf("Failed to submit task: %v", st.Message()), http.StatusInternalServerError)
			}
		} else {
			h.sendError(w, fmt.Sprintf("Failed to submit task: %v", err), http.StatusInternalServerError)
		}
		return
	}

	// Log task submission
	// 记录 task 提交日志。
	h.logger.Info("Task submitted",
		zap.String("task_id", resp.TaskId),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("session_id", req.SessionID),
	)

	// Prepare response
	// 准备 response。
	taskResp := TaskResponse{
		TaskID:    resp.TaskId,
		Status:    resp.Status.String(),
		Message:   resp.Message,
		CreatedAt: time.Now(),
	}

	// Add workflow ID header for tracing
	// 添加 workflow ID header，便于链路追踪。
	/*
		[CH16][→下一站] 交接完成后网关只回两个标识：任务与 workflow 是同一个 ID，会话 ID 也回传，客户端靠它们续接与订阅。
		 1. 把 workflow ID 放进响应头而不是响应体，是为了让代理与前端不必解析正文就能拿到追踪标识。
		 2. 下一站：go/orchestrator/internal/server/service.go :: OrchestratorService.SubmitTask | 跨边界字段变化：七个字段的 gRPC 请求 → 会话取回与输入组装，返回任务标识、状态与 workflow ID。
	*/
	w.Header().Set("X-Workflow-ID", resp.WorkflowId)
	w.Header().Set("X-Session-ID", req.SessionID)

	// Send response
	// 发送 response。
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(taskResp)
}

// SubmitTaskAndGetStreamURL handles POST /api/v1/tasks/stream
// Submits a task and returns a stream URL for SSE consumption.
// SubmitTaskAndGetStreamURL 处理 POST /api/v1/tasks/stream：提交 task 并返回供 SSE 消费的 stream URL。
/*
[CH20][!避坑] 流式接口最容易写成「先提交再在这里等结果」，连接一挂任务就白跑；这段是提交完立刻返回一个地址，把长连接交给独立的订阅端点。
 1. 好处是提交与消费解耦：客户端断线重连只是重新订阅事件流，不会重新触发一次任务。
 2. 也意味着这一层必须能回答「事件从哪读」——地址里带的是任务标识，数据在缓存流里，网关只做搬运。
 3. 反过来如果在这里等，网关就成了长连接服务器，实例数要按并发连接而不是按请求量规划。
*/
func (h *TaskHandler) SubmitTaskAndGetStreamURL(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context from auth middleware
	// 从 auth middleware 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Limit request body size to accommodate multimodal payloads.
	// 限制 request body 大小，以容纳多模态 payload。
	r.Body = http.MaxBytesReader(w, r.Body, attachments.MaxMultimodalBodyBytes)

	// Parse request body
	// 解析 request body。
	var req TaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.sendError(w, fmt.Sprintf("Invalid request body: %v", err), http.StatusBadRequest)
		return
	}

	// Validate request — allow empty query when attachments are present
	// 校验 request——存在附件时允许 query 为空。
	hasAtts := false
	if req.Context != nil {
		if atts, ok := req.Context["attachments"]; ok {
			if attList, ok := atts.([]any); ok && len(attList) > 0 {
				hasAtts = true
			}
		}
	}
	if req.Query == "" && !hasAtts {
		h.sendError(w, "Query is required", http.StatusBadRequest)
		return
	}
	if req.Query == "" && hasAtts {
		req.Query = "[User sent file attachments]"
	}

	// Generate session ID if not provided
	// 未提供 session ID 时生成一个。
	if req.SessionID == "" {
		req.SessionID = uuid.New().String()
	}

	// Extract and store inline base64 attachments from context.attachments.
	// 从 context.attachments 中取出内联 base64 附件并存储。
	if err := h.extractAndStoreContextAttachments(ctx, req.SessionID, req.Context); err != nil {
		h.sendError(w, err.Error(), http.StatusBadRequest)
		return
	}

	// NOTE: Workspace quota check deferred to Phase 2.
	// 注意：workspace 配额检查推迟到 Phase 2。

	// Build gRPC request (reuse same shape as SubmitTask)
	// 构造 gRPC request（沿用与 SubmitTask 相同的结构）。
	grpcReq := &orchpb.SubmitTaskRequest{
		Metadata: &commonpb.TaskMetadata{
			UserId:    userCtx.UserID.String(),
			TenantId:  userCtx.TenantID.String(),
			SessionId: req.SessionID,
			Labels:    map[string]string{},
		},
		Query: req.Query,
	}

	// Apply context, model controls, and mode labels
	// 应用 context、model 控制项与 mode labels。
	if !h.applyTaskContextAndLabels(&req, grpcReq, w, r) {
		return
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Submit task to orchestrator
	// 把 task 提交给 orchestrator。
	resp, err := h.orchClient.SubmitTask(ctx, grpcReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.InvalidArgument:
				h.sendError(w, st.Message(), http.StatusBadRequest)
			case codes.ResourceExhausted:
				h.sendError(w, "Rate limit exceeded", http.StatusTooManyRequests)
			default:
				h.sendError(w, fmt.Sprintf("Failed to submit task: %v", st.Message()), http.StatusInternalServerError)
			}
		} else {
			h.sendError(w, fmt.Sprintf("Failed to submit task: %v", err), http.StatusInternalServerError)
		}
		return
	}

	// Log task submission
	// 记录 task 提交日志。
	h.logger.Info("Task submitted with stream URL",
		zap.String("task_id", resp.TaskId),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("session_id", req.SessionID),
	)

	// Prepare stream URL (clients will use EventSource on this URL)
	// 准备 stream URL（客户端会用 EventSource 连接该地址）。
	streamURL := fmt.Sprintf("/api/v1/stream/sse?workflow_id=%s", resp.WorkflowId)

	// Headers for discoverability
	// 便于发现该接口的 header。
	w.Header().Set("X-Workflow-ID", resp.WorkflowId)
	w.Header().Set("X-Session-ID", req.SessionID)
	w.Header().Set("Link", fmt.Sprintf("<%s>; rel=stream", streamURL))
	w.Header().Set("Content-Type", "application/json")

	// Body with stream URL
	// 包含 stream URL 的 body。
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"workflow_id": resp.WorkflowId,
		"task_id":     resp.TaskId,
		"stream_url":  streamURL,
	})
}

// GetTaskStatus handles GET /api/v1/tasks/{id}
// GetTaskStatus 处理 GET /api/v1/tasks/{id}。
func (h *TaskHandler) GetTaskStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context
	// 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Get task status from orchestrator
	// 从 orchestrator 查询 task 状态。
	grpcReq := &orchpb.GetTaskStatusRequest{
		TaskId: taskID,
	}

	resp, err := h.orchClient.GetTaskStatus(ctx, grpcReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.NotFound {
				h.sendError(w, "Task not found", http.StatusNotFound)
			} else {
				h.sendError(w, fmt.Sprintf("Failed to get task status: %v", st.Message()), http.StatusInternalServerError)
			}
		} else {
			h.sendError(w, fmt.Sprintf("Failed to get task status: %v", err), http.StatusInternalServerError)
		}
		return
	}

	// Prepare response with raw result
	// 准备带原始结果的 response。
	statusResp := TaskStatusResponse{
		TaskID:     resp.TaskId,
		WorkflowID: resp.TaskId, // Same as task_id 注：与 task_id 相同
		Status:     resp.Status.String(),
		Result:     resp.Result, // Always include raw result (plain text or JSON string) 注：始终包含原始结果（纯文本或 JSON 字符串）
		Error:      resp.ErrorMessage,
	}

	// Optionally parse as JSON for backward compatibility (response field)
	// If result is valid JSON, populate response field; otherwise leave it nil
	// 为向后兼容，尝试把 result 解析为 JSON：成功则填充 response 字段，否则保持 nil。
	if resp.Result != "" {
		var responseData map[string]any
		if err := json.Unmarshal([]byte(resp.Result), &responseData); err == nil {
			statusResp.Response = responseData
		}
		// If unmarshal fails, it's plain text - only result field will be populated
		// 反序列化失败说明是纯文本，此时只会填充 result 字段。
	}

	// Enrich with metadata from database (query, session_id, mode, model, provider, tokens, cost, metadata, response)
	// 用数据库中的 metadata 补全 response（query、session_id、mode、model、provider、tokens、cost、metadata、response）。
	var (
		q                sql.NullString
		sid              sql.NullString
		mode             sql.NullString
		modelUsed        sql.NullString
		provider         sql.NullString
		totalTokens      sql.NullInt32
		promptTokens     sql.NullInt32
		completionTokens sql.NullInt32
		totalCost        sql.NullFloat64
		responseJSON     []byte
		metadataJSON     []byte
	)
	row := h.db.QueryRowxContext(ctx, `
		SELECT
			query,
			COALESCE(session_id,''),
			COALESCE(mode,''),
			COALESCE(model_used,''),
			COALESCE(provider,''),
			total_tokens,
			prompt_tokens,
			completion_tokens,
			total_cost_usd,
			COALESCE(response::text, '{}'),
			metadata
		FROM task_executions
		WHERE workflow_id = $1
		LIMIT 1`, taskID)
	if err := row.Scan(&q, &sid, &mode, &modelUsed, &provider, &totalTokens, &promptTokens, &completionTokens, &totalCost, &responseJSON, &metadataJSON); err != nil {
		h.logger.Warn("Failed to scan task metadata", zap.Error(err), zap.String("workflow_id", taskID))
	}
	statusResp.Query = q.String
	statusResp.SessionID = sid.String
	statusResp.Mode = mode.String

	// Populate model and provider if available
	// 若存在则填充 model 与 provider。
	if modelUsed.Valid && modelUsed.String != "" {
		statusResp.ModelUsed = modelUsed.String
	}
	if provider.Valid && provider.String != "" {
		statusResp.Provider = provider.String
	}

	// Populate usage metadata if available
	// 若存在则填充用量 metadata。
	if totalTokens.Valid || totalCost.Valid {
		statusResp.Usage = map[string]any{}
		if totalTokens.Valid && totalTokens.Int32 > 0 {
			statusResp.Usage["total_tokens"] = totalTokens.Int32
		}
		if promptTokens.Valid && promptTokens.Int32 > 0 {
			statusResp.Usage["input_tokens"] = promptTokens.Int32
		}
		if completionTokens.Valid && completionTokens.Int32 > 0 {
			statusResp.Usage["output_tokens"] = completionTokens.Int32
		}
		if totalCost.Valid && totalCost.Float64 > 0 {
			statusResp.Usage["estimated_cost"] = totalCost.Float64
		}
	}

	// Parse and populate unified response if available
	// 若存在则解析并填充 unified response。
	if len(responseJSON) > 0 {
		var unified map[string]any
		if err := json.Unmarshal(responseJSON, &unified); err == nil && len(unified) > 0 {
			statusResp.Unified = unified
		}
	}

	// Parse and populate metadata (citations, etc.) if available
	// 若存在则解析并填充 metadata（citations 等）。
	if len(metadataJSON) > 0 {
		var metadata map[string]any
		if err := json.Unmarshal(metadataJSON, &metadata); err == nil {
			statusResp.Metadata = metadata

			// Extract context from metadata if available (stored as metadata.task_context)
			// 若存在则从 metadata 中取出 context（存放在 metadata.task_context）。
			if taskContext, ok := metadata["task_context"].(map[string]any); ok {
				statusResp.Context = taskContext
			}
		}
	}

	// Add model_breakdown from token_usage table for transparency
	// 从 token_usage 表补充 model_breakdown，便于看清用量构成。
	if statusResp.Metadata == nil {
		statusResp.Metadata = make(map[string]any)
	}
	if breakdown := h.buildModelBreakdown(ctx, taskID); breakdown != nil {
		statusResp.Metadata["model_breakdown"] = breakdown
	}

	// Set timestamps to current time since they're not in the proto
	// proto 中没有时间戳字段，这里设为当前时间。
	statusResp.CreatedAt = time.Now()
	statusResp.UpdatedAt = time.Now()

	h.logger.Debug("Task status retrieved",
		zap.String("task_id", taskID),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("status", resp.Status.String()),
	)

	// Send response
	// 发送 response。
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Workflow-ID", taskID)
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(statusResp)
}

// ListTasks handles GET /api/v1/tasks
// ListTasks 处理 GET /api/v1/tasks。
func (h *TaskHandler) ListTasks(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Parse query params
	// 解析 query 参数。
	q := r.URL.Query()
	limit := parseIntDefault(q.Get("limit"), 20)
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	offset := max(parseIntDefault(q.Get("offset"), 0), 0)
	sessionID := q.Get("session_id")
	statusStr := q.Get("status")

	// Map status to proto
	// 把 status 映射为 proto 取值。
	var statusFilter orchpb.TaskStatus
	switch strings.ToUpper(statusStr) {
	case "QUEUED":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_QUEUED
	case "RUNNING":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_RUNNING
	case "COMPLETED":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_COMPLETED
	case "FAILED":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_FAILED
	case "CANCELLED", "CANCELED":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_CANCELLED
	case "TIMEOUT":
		statusFilter = orchpb.TaskStatus_TASK_STATUS_TIMEOUT
	default:
		statusFilter = orchpb.TaskStatus_TASK_STATUS_UNSPECIFIED
	}

	req := &orchpb.ListTasksRequest{
		UserId:       userCtx.UserID.String(),
		SessionId:    sessionID,
		Limit:        int32(limit),
		Offset:       int32(offset),
		FilterStatus: statusFilter,
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	resp, err := h.orchClient.ListTasks(ctx, req)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			h.sendError(w, st.Message(), http.StatusInternalServerError)
		} else {
			h.sendError(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	// Map to HTTP response shape
	// 映射为 HTTP response 结构。
	out := ListTasksResponse{Tasks: make([]TaskSummary, 0, len(resp.Tasks)), TotalCount: resp.TotalCount}
	for _, t := range resp.Tasks {
		var createdAt, completedAt *time.Time
		if t.CreatedAt != nil {
			ct := t.CreatedAt.AsTime()
			createdAt = &ct
		}
		if t.CompletedAt != nil {
			cp := t.CompletedAt.AsTime()
			completedAt = &cp
		}
		var usage map[string]any
		if t.TotalTokenUsage != nil {
			usage = map[string]any{
				"total_tokens":      t.TotalTokenUsage.TotalTokens,
				"cost_usd":          t.TotalTokenUsage.CostUsd,
				"prompt_tokens":     t.TotalTokenUsage.PromptTokens,
				"completion_tokens": t.TotalTokenUsage.CompletionTokens,
			}
		}
		out.Tasks = append(out.Tasks, TaskSummary{
			TaskID:          t.TaskId,
			Query:           t.Query,
			Status:          t.Status.String(),
			Mode:            t.Mode.String(),
			CreatedAt:       createdAt,
			CompletedAt:     completedAt,
			TotalTokenUsage: usage,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(out)
}

// GetTaskEvents handles GET /api/v1/tasks/{id}/events
// GetTaskEvents 处理 GET /api/v1/tasks/{id}/events。
/*
[CH20][★核心] 读路径不经过编排层：事件从缓存的流里直接读，编排层只负责写，两边靠键名约定对齐。
 1. 这是有意的：查询历史事件是高频、低价值、可重复的操作，让它穿过 Temporal 会把读压力加到唯一的状态记录上。
 2. 状态归属因此很清楚——Temporal 是执行的权威记录，缓存里是给人看的投影，两者不一致时以 Temporal 为准。
 3. 后果：缓存里的流有存活期，过期就查不到；想要长期回放只能读数据库的事件表，而那是另一个接口。
*/
func (h *TaskHandler) GetTaskEvents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if _, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext); !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	q := r.URL.Query()
	limit := parseIntDefault(q.Get("limit"), 50)
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset := max(parseIntDefault(q.Get("offset"), 0), 0)

	rows, err := h.db.QueryxContext(ctx, `
        SELECT workflow_id, type, COALESCE(agent_id,''), COALESCE(message,''), timestamp, COALESCE(seq,0), COALESCE(stream_id,''), COALESCE(payload, '{}')
        FROM event_logs
        WHERE workflow_id = $1
        ORDER BY timestamp ASC
        LIMIT $2 OFFSET $3
    `, taskID, limit, offset)
	if err != nil {
		h.sendError(w, fmt.Sprintf("Failed to load events: %v", err), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	type Event struct {
		WorkflowID string          `json:"workflow_id"`
		Type       string          `json:"type"`
		AgentID    string          `json:"agent_id,omitempty"`
		Message    string          `json:"message,omitempty"`
		Timestamp  time.Time       `json:"timestamp"`
		Seq        uint64          `json:"seq"`
		StreamID   string          `json:"stream_id,omitempty"`
		Payload    json.RawMessage `json:"payload,omitempty"`
	}
	events := []Event{}
	for rows.Next() {
		var e Event
		var payloadBytes []byte
		if err := rows.Scan(&e.WorkflowID, &e.Type, &e.AgentID, &e.Message, &e.Timestamp, &e.Seq, &e.StreamID, &payloadBytes); err != nil {
			h.sendError(w, fmt.Sprintf("Failed to scan event: %v", err), http.StatusInternalServerError)
			return
		}
		if len(payloadBytes) > 0 && string(payloadBytes) != "{}" {
			e.Payload = payloadBytes
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		h.sendError(w, fmt.Sprintf("Failed to read events: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"events": events, "count": len(events)})
}

func parseIntDefault(s string, def int) int {
	if s == "" {
		return def
	}
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	return def
}

// StreamTask handles GET /api/v1/tasks/{id}/stream
// StreamTask 处理 GET /api/v1/tasks/{id}/stream。
func (h *TaskHandler) StreamTask(w http.ResponseWriter, r *http.Request) {
	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Rewrite the request to proxy to admin server
	// This will be handled by the streaming proxy
	// For now, we'll redirect to the SSE endpoint with workflow_id
	// 改为代理到 admin server 的 request，由 streaming proxy 处理；目前直接重定向到带 workflow_id 的 SSE 端点。
	redirectURL := fmt.Sprintf("/api/v1/stream/sse?workflow_id=%s", taskID)

	// Copy any additional query parameters
	// 复制其余 query 参数。
	if types := r.URL.Query().Get("types"); types != "" {
		redirectURL += "&types=" + types
	}
	if lastEventID := r.URL.Query().Get("last_event_id"); lastEventID != "" {
		redirectURL += "&last_event_id=" + lastEventID
	}

	http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)
}

// CancelTask handles POST /api/v1/tasks/{id}/cancel
// CancelTask 处理 POST /api/v1/tasks/{id}/cancel。
func (h *TaskHandler) CancelTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context
	// 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Parse optional request body for reason
	// 解析可选的 request body，取出 reason。
	type cancelRequest struct {
		Reason string `json:"reason,omitempty"`
	}
	var req cancelRequest
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Call CancelTask gRPC
	// Service layer enforces ownership and handles all auth/authorization
	// 调用 CancelTask gRPC；归属校验与 authentication/authorization 全部由 service 层负责。
	cancelReq := &orchpb.CancelTaskRequest{
		TaskId: taskID,
		Reason: req.Reason,
	}
	cancelResp, err := h.orchClient.CancelTask(ctx, cancelReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unauthenticated:
				h.sendError(w, "Unauthorized", http.StatusUnauthorized)
			case codes.PermissionDenied:
				h.sendError(w, "Forbidden", http.StatusForbidden)
			case codes.NotFound:
				h.sendError(w, "Task not found", http.StatusNotFound)
			default:
				h.sendError(w, fmt.Sprintf("Failed to cancel task: %v", st.Message()), http.StatusInternalServerError)
			}
		} else {
			h.sendError(w, fmt.Sprintf("Failed to cancel task: %v", err), http.StatusInternalServerError)
		}
		return
	}

	// Log cancellation
	// 记录取消日志。
	h.logger.Info("Task cancelled",
		zap.String("task_id", taskID),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("reason", req.Reason),
	)

	// Return 202 Accepted
	// 返回 202 Accepted。
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]any{
		"success": cancelResp.Success,
		"message": cancelResp.Message,
	})
}

// PauseTask handles POST /api/v1/tasks/{id}/pause
// PauseTask 处理 POST /api/v1/tasks/{id}/pause。
func (h *TaskHandler) PauseTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context
	// 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Parse optional request body for reason
	// 解析可选的 request body，取出 reason。
	var req struct {
		Reason string `json:"reason,omitempty"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Call PauseTask gRPC (service layer enforces ownership)
	// 调用 PauseTask gRPC（归属校验由 service 层负责）。
	pauseReq := &orchpb.PauseTaskRequest{
		TaskId: taskID,
		Reason: req.Reason,
	}
	pauseResp, err := h.orchClient.PauseTask(ctx, pauseReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unauthenticated:
				h.sendError(w, "Unauthorized", http.StatusUnauthorized)
			case codes.PermissionDenied:
				h.sendError(w, "Forbidden", http.StatusForbidden)
			case codes.NotFound:
				h.sendError(w, "Task not found", http.StatusNotFound)
			default:
				h.sendError(w, st.Message(), http.StatusBadGateway)
			}
			return
		}
		h.sendError(w, "Failed to pause task", http.StatusInternalServerError)
		return
	}

	// Log for audit trail
	// 记录审计日志。
	h.logger.Info("Task pause requested",
		zap.String("task_id", taskID),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("reason", req.Reason),
	)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]any{
		"success": pauseResp.Success,
		"message": pauseResp.Message,
		"task_id": taskID,
	})
}

// ResumeTask handles POST /api/v1/tasks/{id}/resume
// ResumeTask 处理 POST /api/v1/tasks/{id}/resume。
func (h *TaskHandler) ResumeTask(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context
	// 取 user context。
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Parse optional request body for reason
	// 解析可选的 request body，取出 reason。
	var req struct {
		Reason string `json:"reason,omitempty"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Call ResumeTask gRPC (service layer enforces ownership)
	// 调用 ResumeTask gRPC（归属校验由 service 层负责）。
	resumeReq := &orchpb.ResumeTaskRequest{
		TaskId: taskID,
		Reason: req.Reason,
	}
	resumeResp, err := h.orchClient.ResumeTask(ctx, resumeReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unauthenticated:
				h.sendError(w, "Unauthorized", http.StatusUnauthorized)
			case codes.PermissionDenied:
				h.sendError(w, "Forbidden", http.StatusForbidden)
			case codes.NotFound:
				h.sendError(w, "Task not found", http.StatusNotFound)
			default:
				h.sendError(w, st.Message(), http.StatusBadGateway)
			}
			return
		}
		h.sendError(w, "Failed to resume task", http.StatusInternalServerError)
		return
	}

	// Log for audit trail
	// 记录审计日志。
	h.logger.Info("Task resume requested",
		zap.String("task_id", taskID),
		zap.String("user_id", userCtx.UserID.String()),
		zap.String("reason", req.Reason),
	)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]any{
		"success": resumeResp.Success,
		"message": resumeResp.Message,
		"task_id": taskID,
	})
}

// GetControlState handles GET /api/v1/tasks/{id}/control-state
// GetControlState 处理 GET /api/v1/tasks/{id}/control-state。
func (h *TaskHandler) GetControlState(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Get user context (auth required)
	// 取 user context（需要认证）。
	_, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	// Extract task ID from path
	// 从 path 中取出 task ID。
	taskID := r.PathValue("id")
	if taskID == "" {
		h.sendError(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Propagate auth/tracing headers to gRPC metadata
	// 把 auth/tracing header 透传到 gRPC metadata。
	ctx = withGRPCMetadata(ctx, r)

	// Call GetControlState gRPC (service layer enforces ownership)
	// 调用 GetControlState gRPC（归属校验由 service 层负责）。
	stateReq := &orchpb.GetControlStateRequest{TaskId: taskID}
	stateResp, err := h.orchClient.GetControlState(ctx, stateReq)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unauthenticated:
				h.sendError(w, "Unauthorized", http.StatusUnauthorized)
			case codes.PermissionDenied:
				h.sendError(w, "Forbidden", http.StatusForbidden)
			case codes.NotFound:
				h.sendError(w, "Task not found", http.StatusNotFound)
			default:
				h.sendError(w, st.Message(), http.StatusBadGateway)
			}
			return
		}
		h.sendError(w, "Failed to get control state", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"is_paused":     stateResp.IsPaused,
		"is_cancelled":  stateResp.IsCancelled,
		"paused_at":     stateResp.PausedAt,
		"pause_reason":  stateResp.PauseReason,
		"paused_by":     stateResp.PausedBy,
		"cancel_reason": stateResp.CancelReason,
		"cancelled_by":  stateResp.CancelledBy,
	})
}

// buildModelBreakdown queries token_usage table to build detailed model breakdown
// buildModelBreakdown 查询 token_usage 表，构建按 model 拆分的用量明细。
func (h *TaskHandler) buildModelBreakdown(ctx context.Context, workflowID string) []map[string]any {
	// Query token_usage table grouped by model
	// 按 model 分组查询 token_usage 表。
	query := `
		SELECT
			provider,
			model,
			COUNT(*) as executions,
			SUM(total_tokens) as total_tokens,
			SUM(cost_usd) as total_cost,
			COALESCE(SUM(cache_read_tokens), 0) as cache_read_tokens,
			COALESCE(SUM(cache_creation_tokens), 0) as cache_creation_tokens
		FROM token_usage
		WHERE task_id = (
			SELECT id FROM task_executions WHERE workflow_id = $1
		)
		GROUP BY provider, model
		ORDER BY total_cost DESC
	`

	rows, err := h.db.QueryxContext(ctx, query, workflowID)
	if err != nil {
		h.logger.Debug("Failed to query model breakdown", zap.Error(err), zap.String("workflow_id", workflowID))
		return nil
	}
	defer rows.Close()

	var breakdown []map[string]any
	var totalCost float64
	var totalTokens int64

	// First pass: collect data and calculate totals
	// 第一轮：收集数据并计算总量。
	type modelData struct {
		Provider            string
		Model               string
		Executions          int
		Tokens              int64
		Cost                float64
		CacheReadTokens     int64
		CacheCreationTokens int64
	}
	var models []modelData

	for rows.Next() {
		var m modelData
		if err := rows.Scan(&m.Provider, &m.Model, &m.Executions, &m.Tokens, &m.Cost,
			&m.CacheReadTokens, &m.CacheCreationTokens); err != nil {
			h.logger.Debug("Failed to scan model breakdown row", zap.Error(err))
			continue
		}
		models = append(models, m)
		totalCost += m.Cost
		totalTokens += m.Tokens
	}

	// Second pass: build breakdown with percentages
	// 第二轮：计算占比，构建明细。
	for _, m := range models {
		percentage := 0
		if totalCost > 0 {
			percentage = int((m.Cost / totalCost) * 100)
		}

		entry := map[string]any{
			"model":      m.Model,
			"provider":   m.Provider,
			"executions": m.Executions,
			"tokens":     m.Tokens,
			"cost_usd":   m.Cost,
			"percentage": percentage,
		}
		if m.CacheReadTokens > 0 {
			entry["cache_read_tokens"] = m.CacheReadTokens
		}
		if m.CacheCreationTokens > 0 {
			entry["cache_creation_tokens"] = m.CacheCreationTokens
		}
		breakdown = append(breakdown, entry)
	}

	return breakdown
}

// sendError sends an error response
// sendError 发送一个错误 response。
func (h *TaskHandler) sendError(w http.ResponseWriter, message string, code int) {
	writeJSON(w, code, map[string]string{"error": message})
}

// extractAndStoreContextAttachments inspects ctxMap["attachments"] for inline
// base64 data, stores each blob in Redis via the attachment store, and replaces
// the entry with a lightweight reference (id + media_type + filename + size_bytes).
// Attachments without "data" (already references or URL-based) are passed through.
// extractAndStoreContextAttachments 检查 ctxMap["attachments"] 中的内联 base64 数据，把每个 blob 存入 Redis，
// 并替换为轻量引用（id + media_type + filename + size_bytes）；没有 "data" 字段的条目（已是引用或 URL）原样透传。
func (h *TaskHandler) extractAndStoreContextAttachments(ctx context.Context, sessionID string, ctxMap map[string]any) error {
	if ctxMap == nil {
		return nil
	}
	raw, ok := ctxMap["attachments"]
	if !ok {
		return nil
	}
	attList, ok := raw.([]any)
	if !ok {
		return fmt.Errorf("context.attachments must be an array")
	}
	if len(attList) == 0 {
		return nil
	}

	/*
		[CH07][★核心] 附件外置的落点是 Redis 单键，TTL 30 分钟，键名只带一个 12 位随机 id——文件从此不在请求里，也不在任何持久存储里。
		 1. 变形：请求体里的 base64 字符串先解码成字节，再由 attachments.Store 序列化成 JSON（里面仍然带 base64 的 data）写进 shannon:att:<id>；ctxMap 里只留 id、media_type、filename、size_bytes 四个字段。
		 2. 落点：Redis 是唯一副本，30 分钟后自动消失；Python 读到时会把 TTL 再续 30 分钟（attachments.py 的 ATTACHMENT_TTL 也是 1800 秒），所以只要一直没人读、任务又跑得久，文件会在模型看到它之前过期。
		 3. 后果：Python 的解析器读到空值只打一行 warning 就跳过，附件被静默丢弃，模型照着没有文件的 prompt 回答，用户以为文件被看过了。
		 4. 为什么这样切：把几 MB 的 base64 从 proto 与 Temporal payload 里挪走，避免单条 Event History 超限；代价是附件的可用性绑在一个缓存上。
	*/
	attStore := attachments.NewStore(h.redis, 30*time.Minute)
	var refs []any
	var totalDecodedBytes int

	for _, a := range attList {
		am, ok := a.(map[string]any)
		if !ok {
			return fmt.Errorf("each attachment must be an object")
		}

		// If the entry has a "data" field, it contains base64-encoded content
		// that should be offloaded to Redis.
		// 若条目含 "data" 字段，说明内容是 base64 编码，需要转存到 Redis。
		dataStr, hasData := am["data"].(string)
		if !hasData {
			// URL-based or pre-existing ref — require MIME and reject dangerous
			// types only. Per attachment-format-parity §2 P0, unknown / archive /
			// audio-video / octet-stream MIMEs are NOT rejected here: the daemon
			// fetches via URL and uses bash / archive_extract on the other end.
			// Cloud-side extraction (Phase 3) is opportunistic, not a gate.
			// URL 形式或已有引用：只要求 MIME 存在并拒绝危险类型。按 attachment-format-parity §2 P0，
			// 未知/归档/音视频/octet-stream 等 MIME 不在此处拒绝——daemon 会按 URL 拉取，并在另一端用 bash / archive_extract 处理；
			// 云端提取（Phase 3）是机会性的，不作为门禁。
			mt, _ := am["media_type"].(string)
			if mt == "" {
				return fmt.Errorf("attachment media_type is required for URL-based attachments")
			}
			if attachments.IsDangerous(mt) {
				return fmt.Errorf("rejected attachment type: %s (executables / installers are not accepted)", mt)
			}
			ref := make(map[string]any, len(am))
			maps.Copy(ref, am)
			if thumb, ok := sanitizeAttachmentThumbnail(am["thumbnail"]); ok {
				ref["thumbnail"] = thumb
			} else {
				delete(ref, "thumbnail")
			}
			refs = append(refs, ref)
			continue
		}

		/*
			[CH07][★核心] base64 解码这一步同时决定三件事：谁能进来、进来多大、文件名长什么样。
			 1. 谁能进来：media_type 必须存在，且必须落在可提取名单里（PDF、Office、图片、text/*）；可执行文件先被挡掉。URL 形式的附件反而宽松——只查危险类型，压缩包、音视频都放行。
			 2. 进来多大：解码后总量卡在 25 MB，超了直接 400；请求体本身另有 40 MB 上限。两个数字一个管编码前、一个管解码后，配置时容易只看其中一个。
			 3. 文件名：filepath.Base 只留最后一段，去掉路径，防止 ../../etc/passwd 这类穿越；空文件名允许，下游显示成 file。
			 4. 静默点：缩略图超过 50 KB 会被直接丢掉（sanitizeAttachmentThumbnail），不报错也不提示，客户端以为缩略图存下来了。
		*/
		decoded, err := base64.StdEncoding.DecodeString(dataStr)
		if err != nil {
			// Try raw (no-padding) variant.
			// 尝试无 padding 的原始变体。
			decoded, err = base64.RawStdEncoding.DecodeString(dataStr)
			if err != nil {
				return fmt.Errorf("attachment base64 decode failed: %w", err)
			}
		}

		totalDecodedBytes += len(decoded)
		if totalDecodedBytes > attachments.MaxDecodedAttachmentBytes {
			return fmt.Errorf("total attachment size %d bytes exceeds %d byte limit", totalDecodedBytes, attachments.MaxDecodedAttachmentBytes)
		}

		mediaType, _ := am["media_type"].(string)
		filename, _ := am["filename"].(string)
		// Sanitize filename to prevent path traversal (e.g. "../../etc/passwd" → "passwd")
		// 清洗文件名以防路径穿越（如 "../../etc/passwd" → "passwd"）。
		if filename != "" {
			filename = filepath.Base(filename)
		}

		// Require media_type for base64 attachments (prevents silent degradation downstream)
		// base64 附件必须带 media_type，避免下游静默降级。
		if mediaType == "" {
			return fmt.Errorf("attachment media_type is required for base64 attachments")
		}
		// Base64 inline path = cloud actually holds the bytes for an inline LLM
		// content block. Only IsExtractable types make sense here (cloud will
		// forward to Anthropic or run extraction). Passthrough types belong to
		// URL-only refs (see the !hasData branch above). Dangerous types are
		// always rejected.
		// 内联 base64 路径意味着云端真正持有字节，会生成内联 LLM content block，因此只接受 IsExtractable 类型
		// （云端转发给 Anthropic 或执行提取）；passthrough 类型只用于 URL 引用（见上面的 !hasData 分支）；危险类型一律拒绝。
		if attachments.IsDangerous(mediaType) {
			return fmt.Errorf("rejected attachment type: %s (executables / installers are not accepted)", mediaType)
		}
		/*
			[CH07][!坑点] 同一份文件，内联上传和 URL 引用走两套准入：内联必须在可提取白名单里，URL 只要不危险就放行。
			 1. 触发条件：客户端把 zip、mp4、octet-stream 直接 base64 塞进附件的 data 字段，网关返回 400 unsupported attachment type；改成把同一份文件挂到 URL 再传，就通过了。
			 2. 静默后果：错误信息只是提示改用 URL 引用，很多 SDK 会把 400 原样抛给用户；客户端于是只有两条路——自己找地方托管文件，或者放弃上传。
			 3. 业界做法：Anthropic 与 OpenAI 都是「先上传拿 file id，再在消息里引用」，上传端点与消息端点分离，类型检查只做一次且两侧规则一致；这里把检查塞在消息入口，两条路径规则还不同。
			 4. 规避：把准入判定收敛到一个函数，内联与 URL 共用；对不可提取但可透传的类型，自动转成 URL 引用而不是拒绝。
		*/
		if !attachments.IsExtractable(mediaType) {
			return fmt.Errorf("unsupported attachment type for inline upload: %s (use URL-based file_ref instead)", mediaType)
		}

		id, err := attStore.Put(ctx, sessionID, decoded, mediaType, filename)
		if err != nil {
			return fmt.Errorf("failed to store attachment: %w", err)
		}

		ref := map[string]any{
			"id":         id,
			"media_type": mediaType,
			"filename":   filename,
			"size_bytes": len(decoded),
		}
		if thumb, ok := sanitizeAttachmentThumbnail(am["thumbnail"]); ok {
			ref["thumbnail"] = thumb
		}
		refs = append(refs, ref)
	}

	ctxMap["attachments"] = refs
	return nil
}

func sanitizeAttachmentThumbnail(raw any) (string, bool) {
	thumb, ok := raw.(string)
	if !ok {
		return "", false
	}
	if thumb == "" || len(thumb) > attachments.MaxAttachmentThumbnailBytes {
		return "", false
	}
	return thumb, true
}

/*
[CH23][跳过] 此处往下是 workspace 配额检查：按租户的活跃会话数估算存储占用，超了就返回一个专门的错误。
 1. 它与 token 预算没有关系，单位是存储不是用量；两处提交路径上的调用点还写着推迟到下一阶段。
 2. 跳过它不影响本章主线，只需要记住结论：网关不拦 token 超额。
*/
// checkWorkspaceQuota checks if the tenant has exceeded their workspace quota.
// Uses count-based approach: count active sessions for tenant, compare to workspace_max_size_gb.
// This is a simple proxy since each workspace uses approximately 1GB of storage.
// checkWorkspaceQuota 检查 tenant 是否超出 workspace 配额：按活跃 session 数估算
// （假设每个 workspace 约占 1GB），与 workspace_max_size_gb 比较。
/*
[CH20][!避坑] 配额判断放在边缘层而不是编排层，因为它要用数据库里的租户事实，而编排层只该看到已授权的任务。
 1. 估算方式很土：数活跃会话，按每个约一吉字节折算，再和租户上限比——注释里写明了这是近似值。
 2. 好处是拒绝发生在创建 workflow 之前：超额的租户连任务记录都不会产生，不会在事件历史里留一堆必然失败的执行。
 3. 代价是这条规则只有网关知道，绕过网关直接调 gRPC 的路径不受它约束；这是分层留下的缝隙，不是偶然的 bug。
*/
func (h *TaskHandler) checkWorkspaceQuota(ctx context.Context, tenantID uuid.UUID) error {
	// Skip quota check if db is not configured (e.g., in tests)
	// 未配置 db 时跳过配额检查（如测试环境）。
	if h.db == nil {
		return nil
	}

	// Get tenant's workspace quota
	// 获取该 tenant 的 workspace 配额。
	var tenant struct {
		WorkspaceMaxSizeGB sql.NullInt32 `db:"workspace_max_size_gb"`
	}
	err := h.db.GetContext(ctx, &tenant,
		`SELECT workspace_max_size_gb FROM auth.tenants WHERE id = $1`, tenantID)
	if err != nil {
		if err == sql.ErrNoRows {
			// Tenant not found in auth.tenants - use default quota (5GB = 5 workspaces)
			// auth.tenants 中找不到该 tenant——使用默认配额（5GB，即 5 个 workspace）。
			h.logger.Debug("Tenant not found in auth.tenants, using default quota",
				zap.String("tenant_id", tenantID.String()))
			return nil
		}
		h.logger.Warn("Failed to query tenant workspace quota", zap.Error(err))
		// Don't block on quota check failure
		// 配额检查失败时不阻塞主流程。
		return nil
	}

	// If workspace_max_size_gb is not set, use default (5GB)
	// 未设置 workspace_max_size_gb 时使用默认值（5GB）。
	maxWorkspaces := 5
	if tenant.WorkspaceMaxSizeGB.Valid && tenant.WorkspaceMaxSizeGB.Int32 > 0 {
		maxWorkspaces = int(tenant.WorkspaceMaxSizeGB.Int32)
	}

	// Count active sessions for this tenant as a proxy for workspace count
	// 用该 tenant 的活跃 session 数近似 workspace 数量。
	var sessionCount int
	err = h.db.GetContext(ctx, &sessionCount, `
		SELECT COUNT(*) FROM sessions
		WHERE tenant_id = $1 AND deleted_at IS NULL`,
		tenantID)
	if err != nil {
		h.logger.Warn("Failed to count tenant sessions", zap.Error(err))
		// Don't block on count failure
		// 统计失败时不阻塞主流程。
		return nil
	}

	if sessionCount >= maxWorkspaces {
		h.logger.Warn("Workspace quota exceeded",
			zap.String("tenant_id", tenantID.String()),
			zap.Int("session_count", sessionCount),
			zap.Int("max_workspaces", maxWorkspaces))
		return ErrWorkspaceQuotaExceeded
	}

	return nil
}

// SendSwarmMessage handles POST /api/v1/swarm/{workflowID}/message
// Sends a human message to a running SwarmWorkflow's Lead agent.
// SendSwarmMessage 处理 POST /api/v1/swarm/{workflowID}/message：向运行中的 SwarmWorkflow 的 Lead agent 发送人工消息。
func (h *TaskHandler) SendSwarmMessage(w http.ResponseWriter, r *http.Request) {
	// Verify tenant ownership
	// 校验 tenant 归属。
	userCtx, ok := r.Context().Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		h.sendError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		h.sendError(w, "workflow_id is required", http.StatusBadRequest)
		return
	}

	// Verify the workflow belongs to the caller's tenant and get session_id
	// 校验该 workflow 属于调用方 tenant，并取出 session_id。
	if h.db == nil {
		h.sendError(w, "Service unavailable", http.StatusServiceUnavailable)
		return
	}
	var sessionID string
	var tenantID string
	err := h.db.QueryRowContext(r.Context(),
		`SELECT tenant_id, session_id FROM task_executions WHERE workflow_id = $1 LIMIT 1`,
		workflowID).Scan(&tenantID, &sessionID)
	if err != nil {
		h.sendError(w, "Workflow not found", http.StatusNotFound)
		return
	}
	if tenantID != userCtx.TenantID.String() {
		h.sendError(w, "Forbidden", http.StatusForbidden)
		return
	}

	// Limit request body to 64KB to prevent oversized Temporal signal payloads
	// request 体限制 64KB，避免 Temporal signal payload 过大。
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)

	type swarmMessageRequest struct {
		Message string `json:"message"`
	}
	var req swarmMessageRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Message == "" {
		h.sendError(w, "message is required", http.StatusBadRequest)
		return
	}

	const maxMessageLen = 32 * 1024 // 32KB per message 注：每条消息 32KB
	if len(req.Message) > maxMessageLen {
		h.sendError(w, fmt.Sprintf("message too long (%d bytes, max %d)", len(req.Message), maxMessageLen), http.StatusBadRequest)
		return
	}

	ctx := withGRPCMetadata(r.Context(), r)

	resp, err := h.orchClient.SendSwarmMessage(ctx, &orchpb.SendSwarmMessageRequest{
		WorkflowId: workflowID,
		Message:    req.Message,
	})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.InvalidArgument:
				h.sendError(w, st.Message(), http.StatusBadRequest)
			case codes.NotFound:
				h.sendError(w, "Workflow not found", http.StatusNotFound)
			default:
				h.sendError(w, "Failed to send message", http.StatusInternalServerError)
			}
			return
		}
		h.sendError(w, "Failed to send message", http.StatusInternalServerError)
		return
	}

	// Persist HITL message to session history for multi-turn context
	// 把 HITL 消息写入 session history，供多轮 context 使用。
	if h.sessionMgr != nil && sessionID != "" {
		if addErr := h.sessionMgr.AddMessage(r.Context(), sessionID, session.Message{
			ID:        fmt.Sprintf("msg-%d", time.Now().UnixNano()),
			Role:      "user",
			Content:   req.Message,
			Timestamp: time.Now(),
		}); addErr != nil {
			h.logger.Warn("Failed to persist HITL message to session history",
				zap.String("session_id", sessionID),
				zap.Error(addErr))
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": resp.Success,
		"status":  resp.Status,
	})
}
