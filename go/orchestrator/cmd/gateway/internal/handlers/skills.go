/*
[CH05][导读] 三个 GET、零个写操作——技能对外只能「看」，不能建、不能改、也不能让它跑起来。
 1. 角色：ListSkills、GetSkill、GetSkillVersions 三条只读路由，全都直读 registry，没有缓存、没有分页、没有租户过滤，鉴权只靠外层 authMiddleware。
 2. 必看：ListSkills（?category= 走 ListByCategory、否则走 List，两条路径对版本的选择并不一致；响应里的 categories 永远是全量分类，不受过滤影响）；GetSkill（skill 全量 JSON 加 metadata，source_path 是 WalkDir 拿到的真实路径，容器里就是 /app/config/skills/core/*.md，enabled=false 的技能正文照样读得到）；GetSkillVersions（把 GetVersions 的结果重新投影成 Summary，空列表直接当 404）。
 3. 可跳过：文件末尾的 sendError（一行 writeJSON 调用，没有分支，也没有技能语义）——本章真正值得对比的是 List 与 ListByCategory 对版本的不同选择。
 4. 上下游：上游 registry.go::List 与 Get（main.go 把同一指针注入进来）→ 本文件 → 下游到此为止（JSON 直接回客户端，不进 orchestrator，也不留任何审计）。
*/
package handlers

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
/*
[CH05][★核心] 技能 API 是纯只读投影：没有 create/update/delete，更没有 execute——「执行」这件事只发生在任务提交路径上。
 1. 证据：三个 handler 全是 GET，路由注册也只有三条 GET（main.go:776-792）；全仓没有 POST /skills，也没有 /skills/{name}/run。
 2. 含义：技能的生命周期管理等于 git 加重启。数据库里没有技能表，改技能不经过任何 API，也不会留下审计记录。
 3. 对比：这也解释了为什么 dangerous 的授权放在任务提交侧而不是管理侧——因为根本不存在管理侧。
 4. 后果：多租户场景下所有租户共享同一份技能库，无法按租户启用或禁用某个技能（enabled 是文件级全局开关）。
*/
func (h *SkillHandler) ListSkills(w http.ResponseWriter, r *http.Request) {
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
/*
[CH05][!坑点] 详情端点把 source_path 绝对路径与全文一起返回，任何登录用户都能看到部署布局。
 1. 事实：响应里 metadata.source_path 是 entry.SourcePath，即 WalkDir 拿到的真实路径（开发机是相对路径，容器里是 /app/config/skills/core/xxx.md）。
 2. 后果：轻则泄露目录结构，重则暴露 SKILLS_PATH 自定义路径；同时全文返回意味着 enabled 为 false 的技能内容也可被读取。
 3. 对比：Anthropic Agent Skills 的正文只在被选中时进入模型上下文，不作为普通读接口暴露；多数平台的资源详情接口也会剥离物理路径。
 4. 规避：source_path 改成逻辑标识（如 core/test-driven-dev.md），禁用技能在详情里返回 404 或省略 content。
*/
func (h *SkillHandler) GetSkill(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		h.sendError(w, "Skill name is required", http.StatusBadRequest)
		return
	}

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
/*
[CH05][→下一站] 下一站：go/orchestrator/cmd/gateway/internal/handlers/task.go :: applyTaskContextAndLabels | 跨边界字段变化：SkillSummary{name,version} -> 请求体 skill 字符串 -> context["system_prompt"]
 1. 版本端点只是把 GetVersions 的结果再投影一次成 Summary，没有额外语义。
 2. 真正让技能产生效果的入口在下一个文件：任务提交时的查表与注入。
*/
func (h *SkillHandler) GetSkillVersions(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" {
		h.sendError(w, "Skill name is required", http.StatusBadRequest)
		return
	}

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
/*
[CH05][跳过] 文件末尾的 sendError 是最后一个非 handler 函数：一行 writeJSON 调用，没有分支，也没有技能语义。
 1. 错误码全在调用点决定（缺 name 400、未命中 404、空版本列表当 404），这里只负责把 message 包成 {"error": ...}；writeJSON 本身还定义在 workspace.go:596，跨文件复用。
 2. 越过它即可：技能对外只有三条 GET，看完 ListSkills 与 GetSkill 就没有第四个出口。
*/
func (h *SkillHandler) sendError(w http.ResponseWriter, message string, code int) {
	writeJSON(w, code, map[string]string{"error": message})
}
