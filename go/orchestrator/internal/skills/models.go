// Package skills implements a markdown-based skill system compatible with
// Anthropic's Agent Skills specification.
//
// Skills are markdown files with YAML frontmatter that define reusable
// system prompts, tool requirements, and execution constraints.
// skills 包实现与 Anthropic Agent Skills 规范兼容的基于 markdown 的 skill 系统。
// skill 是带 YAML frontmatter 的 markdown 文件，定义可复用的
// system prompt、tool 需求与执行约束。
/*
[CH05][导读] 这 94 行里一个函数都没有，全是类型声明——技能系统的状态形状在这里一次定死，后面三个文件只是往里填数据。
 1. 角色：Skill 是磁盘契约（11 个 frontmatter 字段加正文），SkillEntry 在它外面裹一层来源信息，SkillSummary 是列表页的裁剪投影，SkillDetail 定义了却从没被构造过；SkillRegistry 的三个 map 决定了后面所有查询的形状。
 2. 必看：Skill（唯一直接从 YAML 反序列化的结构，正文靠 `yaml:"-"` 排除了自动填充，只能由 LoadSkill 手工塞进去）；SkillEntry（Key/SourcePath/ContentHash/LoadedAt 四项只活在内存，除了 GetSkill 的 metadata 没有任何地方能看到）；SkillRegistry（skills 一张 map 同时存事实键与 latest 别名，byCategory 与 byName 都只是它的派生索引）。
 3. 可跳过：从 `type SkillDetail` 到文件末尾——这层抽象全仓没有一处构造，GetSkill 是手拼 map 返回的；读它只会让你误以为详情接口有统一模型。
 4. 上下游：上游 loader.go::LoadSkill（产出 Skill）、registry.go::loadFileLocked（包成 SkillEntry）→ 本文件 → 下游 registry.go::List 与 handlers/skills.go::GetSkill（把结构体裁成对外 JSON）。
*/
package skills

import (
	"sync"
	"time"
)

// Skill represents a parsed skill definition from a markdown file.
// Skill 表示从 markdown 文件中解析出的 skill 定义。
/*
[CH05][★核心] 11 个 frontmatter 字段里真正参与运行时决策的只有 4 个，其余是给人看和给 API 回显的装饰。
 1. 参与决策：Content（拼进 system_prompt）、RequiresRole（改 context.role，间接换掉工具白名单）、Dangerous（鉴权门）、Enabled（提交时拒绝）。
 2. 只声明不生效：RequiresTools 与 BudgetMax 会被解析、被回显、甚至被写进 context，但没有任何一行代码拿它们去裁剪工具或限制预算。
 3. 设计动机：把「技能声明需要什么」与「平台授予什么」彻底分开，声明留作契约与展示，授权仍归 role——第三方技能文件因此无法自我提权。
 4. 落点：结构体只活在 gateway 进程内存，随重启重建；但新会话的第一个任务会把整份 context 存进 Postgres 的 session first_task_context（service.go:532-534），技能正文因此留下持久副本，改文件也删不掉。
*/
type Skill struct {
	Name          string         `yaml:"name"`
	Version       string         `yaml:"version"`
	Author        string         `yaml:"author"`
	Category      string         `yaml:"category"`
	Description   string         `yaml:"description"`
	RequiresTools []string       `yaml:"requires_tools"`
	RequiresRole  string         `yaml:"requires_role"`
	BudgetMax     int            `yaml:"budget_max"`
	Dangerous     bool           `yaml:"dangerous"`
	Enabled       bool           `yaml:"enabled"`
	Metadata      map[string]any `yaml:"metadata"`
	Content       string         `yaml:"-"` // Markdown content after frontmatter 注：frontmatter 之后的 Markdown 内容
}

// SkillRegistry manages loaded skills with thread-safe access.
// SkillRegistry 以线程安全方式管理已加载的 skill。
type SkillRegistry struct {
	mu         sync.RWMutex
	skills     map[string]SkillEntry   // Key: "name@version" or "name" for latest 注：键为 "name@version"，或 "name" 表示最新版本
	byCategory map[string][]string     // Category -> skill keys 注：类别 -> skill 键
	byName     map[string][]SkillEntry // Name -> all versions (sorted by version desc) 注：名称 -> 所有版本（按版本降序）
}

// SkillEntry wraps a skill with loading metadata.
// SkillEntry 用加载 metadata 包装 skill。
type SkillEntry struct {
	Key         string
	Skill       *Skill
	SourcePath  string
	ContentHash string // SHA256 of file content 注：文件内容的 SHA256
	LoadedAt    time.Time
}

// SkillSummary is a lightweight representation for API responses.
// SkillSummary 是用于 API response 的轻量表示。
/*
[CH05][跳过] Summary 是给列表页的投影，字段裁剪本身就是信息丢失，不值得逐字段读。
 1. 它砍掉了 author、requires_role、budget_max、metadata、content——所以 /api/v1/skills 列表页无法回答「这个技能会不会改 role」。
 2. RequiresTools 与 Dangerous 被保留，容易让人误以为列表页能判断技能可用性；真正的判断在执行期，不在投影里。
 3. 扫一眼字段名即可，要看全貌走 GetSkill。
*/
type SkillSummary struct {
	Name          string   `json:"name"`
	Version       string   `json:"version"`
	Category      string   `json:"category"`
	Description   string   `json:"description"`
	RequiresTools []string `json:"requires_tools"`
	Dangerous     bool     `json:"dangerous"`
	Enabled       bool     `json:"enabled"`
}

// SkillDetail includes full skill information for API responses.
// SkillDetail 包含用于 API response 的完整 skill 信息。
/*
[CH05][→下一站] 下一站：go/orchestrator/internal/skills/loader.go :: LoadSkill | 跨边界字段变化：markdown 字节 -> YAML frontmatter -> Skill 结构体（Enabled 在反序列化前被预置为 true）
 1. SkillDetail 定义了却没人用——GetSkill 是手拼 map 返回的，这层抽象从未落地，属于结构性死代码。
 2. 往下走，看磁盘上的字节怎么变成上面这些字段。
*/
type SkillDetail struct {
	Skill    *Skill         `json:"skill"`
	Metadata map[string]any `json:"metadata"`
}
