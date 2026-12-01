/*
[CH05][导读] 它不是调度器、也不执行任何技能：只是一个启动时灌满、之后只读的字典，全部复杂度都来自「一个技能在 map 里占两个键」。
 1. 角色：LoadDirectory 遍历磁盘，loadFileLocked 一次写四个落点，Finalize 只做版本排序与 dangerous 校验，其余方法都是这四份数据的只读视图。
 2. 必看：loadFileLocked（skills[name@version] 存事实、skills[name] 存 latest 别名、byName 追加全量、byCategory 追加版本化键——四处写在同一把锁里，任一步返回 error 就整次加载中止）；LoadDirectory（WalkDir 递归只收 .md、跳过 README.md，目录不存在静默 return nil，其它错误原样上抛）；Finalize（给 byName 排降序供 GetVersions 用，再校验 dangerous 必须有 description；它不修正 latest，也不过滤 disabled）；List（唯一正确处理版本的视图：latest.Key 与 entry.Key 不等就跳过）。
 3. 可跳过：从 Get 到 Count——一次 RLock 加一次 map 读，没有任何分支；真正值得对比的是 List 与 ListByCategory 对版本的不同选择。
 4. 上下游：上游 main.go::main（把 ResolveSkillDirs 的每个目录喂给 LoadDirectory）→ 本文件 → 下游 handlers/skills.go::ListSkills 与 handlers/task.go::applyTaskContextAndLabels（都只经 Get/List 读它）。
*/
package skills

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// NewRegistry creates a new empty skill registry.
// NewRegistry 创建空的 skill 注册表。
func NewRegistry() *SkillRegistry {
	return &SkillRegistry{
		skills:     make(map[string]SkillEntry),
		byCategory: make(map[string][]string),
		byName:     make(map[string][]SkillEntry),
	}
}

// LoadDirectory scans a directory recursively for *.md skill files.
// LoadDirectory 递归扫描目录中的 *.md skill 文件。
func (r *SkillRegistry) LoadDirectory(root string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Check if directory exists
	// 检查目录是否存在
	info, err := os.Stat(root)
	if err != nil {
		if os.IsNotExist(err) {
			// Directory doesn't exist, skip silently (common for optional overlays)
			// 目录不存在时静默跳过（对可选覆盖层很常见）
			return nil
		}
		return fmt.Errorf("failed to stat directory %s: %w", root, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", root)
	}

	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		// Skip directories and non-markdown files
		// 跳过目录和非 markdown 文件
		if d.IsDir() || filepath.Ext(path) != ".md" {
			return nil
		}

		// Skip README files
		// 跳过 README 文件
		if d.Name() == "README.md" {
			return nil
		}

		return r.loadFileLocked(path)
	})
}

// loadFileLocked loads a single skill file. Caller must hold the lock.
// loadFileLocked 加载单个 skill 文件。调用方必须持有锁。
/*
[CH05][★核心] 一个技能在 map 里占两个键：name@version 是事实，name 是指向最高版本的别名——同 map 双写是全部版本语义的来源。
 1. 机制：skills[name@version] 存事实条目，skills[name] 存别名；后者只在 CompareVersions 严格大于时覆盖，所以别名永远指向当前最高版本。
 2. 连带副作用：List() 靠「latest.Key 不等于 entry.Key 就跳过」过滤版本化键；Get(name) 命中别名，Get(name@version) 命中事实键——一个函数承担两种查询语义。
 3. 状态落点：全部在进程内存，无持久化、无审计；重启后按 WalkDir 顺序重建，latest 可能因文件增删而变，且没有任何记录。
 4. 设计动机：用一张 map 同时满足「列最新」与「按版本取」，省掉第二层结构；代价是遍历时处处要判别名，分类视图就漏判了（见后）。
*/
func (r *SkillRegistry) loadFileLocked(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("failed to read skill file %s: %w", path, err)
	}

	skill, err := LoadSkill(bytes.NewReader(content))
	if err != nil {
		return fmt.Errorf("failed to parse skill from %s: %w", path, err)
	}

	// Create registry entry
	// 创建 registry 条目
	key := fmt.Sprintf("%s@%s", skill.Name, skill.Version)
	entry := SkillEntry{
		Key:         key,
		Skill:       skill,
		SourcePath:  path,
		ContentHash: CalculateContentHash(content),
		LoadedAt:    time.Now(),
	}

	// Check for duplicate versioned key
	// 检查是否重复的带版本 key
	/*
		[CH05][!坑点] 重名即返回 error，而 error 会中断整个 WalkDir——一个坏文件让它后面的所有技能静默消失。
		 1. 条件：两个目录存在同 name 同 version 的文件，或同一目录里复制了一份；解析失败走的是同一条路。
		 2. 后果：loadFileLocked 返回 error，WalkDir 立即停止，LoadDirectory 返回 error，而 main.go 只 logger.Warn 后继续启动。注册表处于「加载了一半」的状态，缺哪些技能取决于文件名排序。
		 3. 更糟：YAML 写错一个缩进，也会把它之后的文件全部截断，而不是只跳过出错的那一个——错误粒度与影响范围完全不匹配。
		 4. 业界对照：Anthropic/Claude Code 的技能目录按目录名去重，冲突在加载期显式列出全部冲突项；npm/pip 也是先收集再统一报，而不是首错即停。
		 5. 规避：WalkDir 回调里把错误记录后返回 nil 继续遍历，冲突单独收集成 []error 一次性打日志；至少把 Warn 升级成启动指标。
	*/
	if existing, ok := r.skills[key]; ok {
		return fmt.Errorf("duplicate skill %s found in %s (already loaded from %s)",
			key, path, existing.SourcePath)
	}

	// Store by versioned key
	// 按带版本 key 存储
	r.skills[key] = entry

	// Track all versions by name
	// 按名称跟踪所有版本
	r.byName[skill.Name] = append(r.byName[skill.Name], entry)

	// Update latest pointer (highest version)
	// 更新 latest 指针（最高版本）
	/*
		[CH05][★核心] latest 指针用严格大于更新：版本相等时先到先得，而「先到」由 WalkDir 的字典序遍历决定。
		 1. 机制：!ok 时无条件写入，ok 时必须 CompareVersions 大于 0 才覆盖；相等（含 1.2.3 与 1.2.3-beta 这种伪相等）不覆盖。
		 2. 后果：latest 的选择依赖目录遍历顺序，同一份代码在不同文件系统上可能给出不同技能正文；Get(name) 与 List() 都吃这个结果。
		 3. 动机：避免相等版本互相覆盖造成「后加载的赢」这种更隐蔽的行为；代价是把不确定性换成了顺序依赖。
		 4. 规避：相等时显式报冲突（与上一条合并处理），或在键里保留来源路径做 tie-break 并记日志。
	*/
	if latest, ok := r.skills[skill.Name]; !ok || CompareVersions(skill.Version, latest.Skill.Version) > 0 {
		r.skills[skill.Name] = entry
	}

	// Index by category
	// 按 category 建索引
	if skill.Category != "" {
		r.byCategory[skill.Category] = append(r.byCategory[skill.Category], key)
	}

	return nil
}

// Get retrieves a skill by key (name or name@version).
// Returns the skill entry and true if found, or empty entry and false if not.
// Get 按 key（name 或 name@version）获取 skill。
// 找到时返回 skill 条目与 true，否则返回空条目与 false。
func (r *SkillRegistry) Get(key string) (SkillEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, ok := r.skills[key]
	return entry, ok
}

// List returns all skills as summaries (latest versions only).
// List 以摘要形式返回所有 skill（仅最新版本）。
func (r *SkillRegistry) List() []SkillSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()

	seen := make(map[string]bool)
	var summaries []SkillSummary

	for _, entry := range r.skills {
		// Only include each skill once (latest version)
		// 每个 skill 只包含一次（最新版本）
		if seen[entry.Skill.Name] {
			continue
		}

		// Skip if this is a versioned key and not the latest
		// 若为带版本的键且不是最新版本则跳过
		latest, ok := r.skills[entry.Skill.Name]
		if ok && latest.Key != entry.Key {
			continue
		}

		seen[entry.Skill.Name] = true
		summaries = append(summaries, SkillSummary{
			Name:          entry.Skill.Name,
			Version:       entry.Skill.Version,
			Category:      entry.Skill.Category,
			Description:   entry.Skill.Description,
			RequiresTools: entry.Skill.RequiresTools,
			Dangerous:     entry.Skill.Dangerous,
			Enabled:       entry.Skill.Enabled,
		})
	}

	// Sort by name for consistent output
	// 按名称排序，保证输出稳定
	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].Name < summaries[j].Name
	})

	return summaries
}

// ListByCategory filters skills by category.
// ListByCategory 按 category 过滤 skill。
/*
[CH05][!坑点] 分类视图与全量视图对版本的选择不一致：List 取最新，ListByCategory 取遍历到的第一个。
 1. 机制：ListByCategory 遍历 byCategory 里的版本化键，用 seen[name] 去重、先到先得；它完全没有查 skills[name] 这个 latest 别名。
 2. 后果：装了 demo@1.0.0 与 demo@2.0.0 时，GET /api/v1/skills 显示 2.0.0，GET /api/v1/skills?category=development 可能显示 1.0.0——同一个技能两个版本号，前端无法自洽。
 3. 条件：仅在存在同名多版本时触发；单版本仓库里永远看不到，所以测试很容易漏。
 4. 规避：分类视图改为按 name 聚合后取 latest 别名（与 List 共用同一段投影代码），或在 byCategory 里只存 latest 的键。
*/
func (r *SkillRegistry) ListByCategory(category string) []SkillSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()

	keys, ok := r.byCategory[category]
	if !ok {
		return []SkillSummary{}
	}

	seen := make(map[string]bool)
	var summaries []SkillSummary

	for _, key := range keys {
		entry, ok := r.skills[key]
		if !ok {
			continue
		}

		// Deduplicate by name (in case multiple versions in same category)
		// 按名称去重（防止同一分类下存在多个版本）
		if seen[entry.Skill.Name] {
			continue
		}
		seen[entry.Skill.Name] = true

		summaries = append(summaries, SkillSummary{
			Name:          entry.Skill.Name,
			Version:       entry.Skill.Version,
			Category:      entry.Skill.Category,
			Description:   entry.Skill.Description,
			RequiresTools: entry.Skill.RequiresTools,
			Dangerous:     entry.Skill.Dangerous,
			Enabled:       entry.Skill.Enabled,
		})
	}

	// Sort by name for consistent output
	// 按名称排序，保证输出稳定
	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].Name < summaries[j].Name
	})

	return summaries
}

// Categories returns all unique categories.
// Categories 返回所有唯一的 category。
/*
[CH05][跳过] Categories 只是把 byCategory 的键取出来排序，纯展示辅助。
 1. 没有任何业务分支依赖它，唯一调用点是 ListSkills 响应里的 categories 字段。
 2. 唯一值得注意的是它包含「有技能但全被禁用」的分类——禁用不影响索引。
*/
func (r *SkillRegistry) Categories() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	categories := make([]string, 0, len(r.byCategory))
	for cat := range r.byCategory {
		categories = append(categories, cat)
	}
	sort.Strings(categories)
	return categories
}

// Count returns the total number of unique skills (by name, not version).
// Count 返回去重后的 skill 总数（按名称，非按版本）。
func (r *SkillRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byName)
}

// Finalize validates all loaded skills after all directories are loaded.
// Call this after all LoadDirectory calls complete.
// Finalize 在所有目录加载完成后校验全部已加载的 skill。
// 需在所有 LoadDirectory 调用之后调用。
func (r *SkillRegistry) Finalize() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Sort versions for each skill name (descending)
	// 为每个 skill 名称的版本排序（降序）
	for name, entries := range r.byName {
		sort.Slice(entries, func(i, j int) bool {
			return CompareVersions(entries[i].Skill.Version, entries[j].Skill.Version) > 0
		})
		r.byName[name] = entries
	}

	// Validate that dangerous skills have descriptions
	// 校验危险 skill 必须有描述
	for _, entry := range r.skills {
		if entry.Skill.Dangerous && entry.Skill.Description == "" {
			return fmt.Errorf("dangerous skill %q must have a description", entry.Skill.Name)
		}
	}

	return nil
}

// GetVersions returns all versions of a skill by name, sorted descending.
// GetVersions 按名称返回某个 skill 的所有版本，降序排列。
/*
[CH05][→下一站] 下一站：go/orchestrator/internal/skills/paths.go :: ResolveSkillDirs | 跨边界字段变化：注册表查询 -> 目录清单（目录清单决定注册表里能有什么）
 1. GetVersions 返回的是 Finalize 排过序的副本；没调 Finalize 就是 WalkDir 顺序，这一点在测试里最容易踩。
 2. 注册表的内容完全由「扫了哪些目录」决定，下一站看目录是怎么定的。
*/
func (r *SkillRegistry) GetVersions(name string) []SkillEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entries, ok := r.byName[name]
	if !ok {
		return nil
	}

	// Return a copy to avoid mutation
	// 返回副本，避免被调用方改动
	result := make([]SkillEntry, len(entries))
	copy(result, entries)
	return result
}
