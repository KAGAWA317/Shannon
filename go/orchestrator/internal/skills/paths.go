/*
[CH05][导读] 全章最短的文件，却是唯一能解释「明明装了技能却一个都看不到」的地方——它决定哪些目录压根不会被打开。
 1. 角色：DefaultSkillDirs 是两条硬编码路径且都指向 core，ResolveSkillDirs 在有 SKILLS_PATH 时整体换掉默认值，splitSearchPaths 负责按路径分隔符切开并清洗。
 2. 必看：DefaultSkillDirs（相对路径服务「从仓库根起进程」，绝对路径服务容器挂载；README 里画的 user/ 与 vendor/ 两条根本不在列表里）；ResolveSkillDirs（空串等于没设，一旦非空就是替换而非追加，漏写 core 就一个内置技能都没有）；splitSearchPaths（TrimSpace 之后空段直接丢、路径做 Clean——多打一个分隔符只是少一个目录，不会报错）。
 3. 可跳过：从 SkillsPathEnvVar 到文件末尾——这个常量全仓没有任何引用，ResolveSkillDirs 自己也是硬写字符串，属于声明了没用上的死常量。
 4. 上下游：上游 main.go::main（启动时调一次 ResolveSkillDirs）→ 本文件 → 下游 registry.go::LoadDirectory（逐个消费；不存在的目录被它静默跳过，于是配置错误看起来像「技能库为空」）。
*/
package skills

import (
	"os"
	"path/filepath"
	"strings"
)

// DefaultSkillDirs are the default directories to search for skills.
// These are tried in order; missing directories are skipped.
// DefaultSkillDirs 是搜索 skill 的默认目录。
// 按顺序尝试；缺失的目录跳过。
/*
[CH05][★核心] 默认只扫 core 一个目录，README 承诺的 user/ 与 vendor/ 默认根本不在搜索路径里。
 1. 事实：DefaultSkillDirs 只有 config/skills/core 与 /app/config/skills/core 两条，都是 core；而 config/skills/README.md 与 docs/skills-system.md 画了 core/user/vendor 三棵树。
 2. 后果：把技能丢进 config/skills/user/ 不会生效，必须显式设 SKILLS_PATH；而一旦设置就整体替换默认值，忘了带 core 就一个内置技能都没有。
 3. 设计动机：相对路径适配「从仓库根起进程」，绝对路径适配容器挂载；两条同时命中时，同 name@version 会撞重复键，触发上一条的中断。
 4. 规避：默认值改成 core+user+vendor 三段，或让 SKILLS_PATH 变前置追加而不是替换。
*/
var DefaultSkillDirs = []string{
	"config/skills/core",      // Development: relative to working directory 注：开发环境：相对于工作目录
	"/app/config/skills/core", // Container: mounted config path 注：容器环境：挂载的 config 路径
}

// ResolveSkillDirs returns the skill directories to scan.
//
// If SKILLS_PATH environment variable is set, it's used as a path-separated
// list of directories (like PATH). Otherwise, DefaultSkillDirs are used.
//
// Order matters for potential future override semantics. For now, we load
// everything and reject duplicates.
// ResolveSkillDirs 返回要扫描的 skill 目录。
// 若设置了 SKILLS_PATH 环境变量，则以其作为路径分隔的目录列表
// （类似 PATH）。否则使用 DefaultSkillDirs。
// 顺序对将来可能的覆盖语义有意义。目前会全部加载并拒绝重复项。
/*
[CH05][!坑点] SKILLS_PATH 是替换不是追加，且缺失目录被静默跳过——配错一个字母，技能全没了还不报错。
 1. 条件：SKILLS_PATH 设为 /custom/skills（漏了 core），或路径拼错、容器里没挂载。
 2. 后果：LoadDirectory 对 os.IsNotExist 直接 return nil，main.go 看不到任何错误，启动日志只有 total_skills=0——一个「空技能库」的正常启动。
 3. 业界对照：Claude Code 的技能目录是约定式叠加（用户级 ~/.claude/skills 与项目级 .claude/skills 并存，项目覆盖用户），缺一个不影响其他；Anthropic Agent Skills 同样支持多来源。
 4. 规避：加载后若 total_skills 为 0 打 Warn 或直接 Fatal，并在启动日志列出每个目录的命中数与跳过原因。
*/
func ResolveSkillDirs() []string {
	if env := strings.TrimSpace(os.Getenv("SKILLS_PATH")); env != "" {
		return splitSearchPaths(env)
	}
	return DefaultSkillDirs
}

// splitSearchPaths splits a path-list string (like PATH) into individual paths.
// Empty entries are skipped and paths are cleaned.
// splitSearchPaths 把类似 PATH 的路径列表字符串拆成单个路径。
// 跳过空项并清洗路径。
func splitSearchPaths(value string) []string {
	parts := strings.Split(value, string(os.PathListSeparator))
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, filepath.Clean(p))
		}
	}
	return out
}

// SkillsPathEnvVar is the environment variable name for custom skill paths.
// SkillsPathEnvVar 是自定义 skill 路径的环境变量名。
/*
[CH05][→下一站] 下一站：go/orchestrator/cmd/gateway/main.go :: main | 跨边界字段变化：目录列表 []string -> Registry 实例 -> 注入 TaskHandler 与 SkillHandler
 1. 目录清单只是输入，真正的装配在 gateway 启动的十几行里。
 2. 往下看这十几行里的错误处理差异：加载失败 Warn，收敛失败 Fatal。
*/
const SkillsPathEnvVar = "SKILLS_PATH"
