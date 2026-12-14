package handlers

// [SG2:go6.gw.skills.readonly-get] 技能对外只有三条 GET——ListSkills、GetSkill、GetSkillVersions——全部直读注入的 registry 指针，没有缓存、没有分页、也没有租户过滤，鉴权只靠外层 authMiddleware。
// 所以技能的生命周期管理等于改文件加重启：库里没有技能表，enabled 是文件级全局开关，多租户共享同一份技能库，改技能既不经过 API 也不留审计。
// ?category= 走 ListByCategory、否则走 List，分类过滤只影响 skills 数组，响应里的 categories 恒为全量分类，把它当「当前分类下的细分枚举」会多出一堆空分类。
import (
	"encoding/json"
	"net/http"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/skills"
	"go.uber.org/zap"
)

// SkillHandler handles skill-related HTTP requests.
// SkillHandler 处理 skill 相关的 HTTP 请求。
type SkillHandler struct {
	registry *skills.SkillRegistry
	logger   *zap.Logger
}

// NewSkillHandler creates a new skill handler.
// NewSkillHandler 创建新的 skill handler。
func NewSkillHandler(registry *skills.SkillRegistry, logger *zap.Logger) *SkillHandler {
	return &SkillHandler{
		registry: registry,
		logger:   logger,
	}
}

// ListSkills handles GET /api/v1/skills
// ListSkills 处理 GET /api/v1/skills
func (h *SkillHandler) ListSkills(w http.ResponseWriter, r *http.Request) {
	// [SG2:go6.gw.skills.no-write-surface] 技能 API 是纯只读投影：三条路由全部注册成 GET，全仓没有 POST /skills，也没有 /skills/{name}/run，「执行」这件事只发生在任务提交路径上。
	// 于是技能的生命周期管理等于改文件加重启：库里没有技能表，改技能既不经过任何 API，也不留审计记录，dangerous 的授权只能落在提交侧——因为不存在管理侧。
	// 后果是多租户共享同一份技能库，enabled 是文件级全局开关，没有按租户启停的入口，隔离只剩外层鉴权与提交时的查表两道。
	category := r.URL.Query().Get("category")

	var skillList []skills.SkillSummary
	if category != "" {
		skillList = h.registry.ListByCategory(category)
	} else {
		skillList = h.registry.List()
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"skills":     skillList,
		"count":      len(skillList),
		"categories": h.registry.Categories(),
	})
}

// GetSkill handles GET /api/v1/skills/{name}
// GetSkill 处理 GET /api/v1/skills/{name}
func (h *SkillHandler) GetSkill(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		h.sendError(w, "Skill name is required", http.StatusBadRequest)
		return
	}

	// [SG2:go6.gw.skills.detail-leaks-path] 详情端点把 entry.SourcePath 原样回给客户端，那正是 WalkDir 拿到的真实路径——容器里就是 /app/config/skills/core/*.md，任何登录用户都能看到部署布局。
	// 同一响应还带 content_hash 与 loaded_at，且完全不看 enabled：文件里 enabled=false 的技能正文照样读得到，禁用只影响模型侧注入，不构成读权限。
	// 要改就把 source_path 换成逻辑标识、对禁用技能回 404 或省略 content；现在的形状把「能读」和「能用」混成了同一件事。
	entry, ok := h.registry.Get(name)
	if !ok {
		h.sendError(w, "Skill not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"skill": entry.Skill,
		"metadata": map[string]any{
			"source_path":  entry.SourcePath,
			"content_hash": entry.ContentHash,
			"loaded_at":    entry.LoadedAt,
		},
	})
}

// GetSkillVersions handles GET /api/v1/skills/{name}/versions
// GetSkillVersions 处理 GET /api/v1/skills/{name}/versions
func (h *SkillHandler) GetSkillVersions(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		h.sendError(w, "Skill name is required", http.StatusBadRequest)
		return
	}

	// [SG2:go6.gw.skills.versions-projection] 版本端点只做投影：GetVersions 的每条 entry 被压成七个摘要字段，content 与 source_path 都不在其中，所以按版本读正文没有任何 API 可用。
	// 空列表不许当成功：len(versions)==0 直接回 404「Skill not found」，与 GetSkill 未命中同码，调用方分不出「技能不存在」和「技能存在但一个版本都没登记」。
	versions := h.registry.GetVersions(name)
	if len(versions) == 0 {
		h.sendError(w, "Skill not found", http.StatusNotFound)
		return
	}

	// Convert to summaries
	// 转换为摘要列表。
	var summaries []skills.SkillSummary
	for _, entry := range versions {
		summaries = append(summaries, skills.SkillSummary{
			Name:          entry.Skill.Name,
			Version:       entry.Skill.Version,
			Category:      entry.Skill.Category,
			Description:   entry.Skill.Description,
			RequiresTools: entry.Skill.RequiresTools,
			Dangerous:     entry.Skill.Dangerous,
			Enabled:       entry.Skill.Enabled,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"name":     name,
		"versions": summaries,
		"count":    len(summaries),
	})
}

// sendError sends an error response.
// sendError 发送错误响应。
func (h *SkillHandler) sendError(w http.ResponseWriter, message string, code int) {
	// [SG2:go6.gw.skills.send-error] sendError 只把 message 包成 {"error": ...} 再交给 writeJSON，没有分支：状态码全由调用点决定，缺 name 400、未命中 404、空版本列表也当 404。
	// 它把「技能不存在」与「技能存在但一个版本都没登记」压成同一个 404，调用方无法据此区分；writeJSON 自身定义在 workspace.go，跨文件复用。
	writeJSON(w, code, map[string]string{"error": message})
}
