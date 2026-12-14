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
	// [SG2:go6.skills.registry-four-writes] 注册表不是调度器，只是启动时灌满、之后只读的字典；复杂度全来自「一个技能在 map 里占两个键」。
	// loadFileLocked 一次写四个落点：skills[name@version] 存事实、skills[name] 存 latest 别名、byName 追加全量、byCategory 追加版本化键，全在同一把锁里。
	// LoadDirectory 用 WalkDir 只收 .md、跳过 README.md；Finalize 只排版本与校验 dangerous 有 description，既不修 latest 也不过滤 disabled。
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
func (r *SkillRegistry) loadFileLocked(path string) error {
	// [SG2:go6.skills.dual-key] skills[name@version] 是事实条目，skills[name] 是指向最高版本的别名，同 map 双写是全部版本语义的来源。
	// 一个 Get 因此承担两种查询语义：Get(name) 命中别名，Get(name@version) 命中事实；List 靠「latest.Key 与 entry.Key 不等就跳过」过滤版本化键。
	// 全部在进程内存，无持久化、无审计；重启后按 WalkDir 顺序重建，latest 可能因文件增删而变且不留记录。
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
	if existing, ok := r.skills[key]; ok {
		return fmt.Errorf("duplicate skill %s found in %s (already loaded from %s)",
			key, path, existing.SourcePath)
	}

	// Store by versioned key
	// 按带版本 key 存储
	// [SG2:go6.skills.duplicate-aborts-walk] 重复键直接返回 error，而 error 会中断整个 WalkDir：一个坏文件让它后面的所有技能都没被加载。
	// 触发条件是两个目录同 name 同 version，或同一目录复制了一份；YAML 写错走同一条路，错一个缩进就截断后面全部文件。
	// 后果被吞在启动日志里：main.go 对 LoadDirectory 的 error 只 Warn 后继续，注册表停在「加载了一半」，缺哪些取决于文件名排序。
	r.skills[key] = entry

	// Track all versions by name
	// 按名称跟踪所有版本
	r.byName[skill.Name] = append(r.byName[skill.Name], entry)

	// Update latest pointer (highest version)
	// 更新 latest 指针（最高版本）
	if latest, ok := r.skills[skill.Name]; !ok || CompareVersions(skill.Version, latest.Skill.Version) > 0 {
		// [SG2:go6.skills.latest-strict-greater] latest 指针用严格大于更新：不存在就写入，存在则必须 CompareVersions > 0 才覆盖，相等不动。
		// 而「相等」被三段整数近似放大：1.2.3-beta 与 1.2.3 视为同版，谁先被扫到谁当 latest。
		// 所以 latest 依赖 WalkDir 的字典序而不是版本声明；Get(name) 与 List 都吃这个结果，换文件系统可能换正文。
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
func (r *SkillRegistry) ListByCategory(category string) []SkillSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// [SG2:go6.skills.category-first-wins] 分类视图与全量视图选版本的规则不一致：List 取 latest 别名，ListByCategory 取 byCategory 里先遍历到的那个。
	// ListByCategory 只用 seen[name] 去重、先到先得，从不查 skills[name]；demo@1.0.0 与 demo@2.0.0 并存时两个接口可能给出不同版本号。
	// 只有同名多版本才触发，单版本仓库永远看不到，测试最容易漏；修法是与 List 共用同一段投影。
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
func (r *SkillRegistry) Categories() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// [SG2:go6.skills.categories-index-only] Categories 只把 byCategory 的键取出来排序，没有任何业务分支依赖它。
	// 唯一调用点是列表响应的 categories 字段；它包含「有技能但全被禁用」的分类，因为禁用不影响索引。
	// 同理 Count 走的是 len(byName)，按名字计数而不是按 map 条目，所以版本不会让它翻倍。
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
func (r *SkillRegistry) GetVersions(name string) []SkillEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// [SG2:go6.skills.getversions-finalize-order] GetVersions 返回 byName 的副本，顺序就是当前切片的顺序：只有跑过 Finalize 才是版本降序。
	// 没调 Finalize 时顺序是 WalkDir 的加载顺序，所以测试里直接 LoadDirectory 后断言版本顺序会假失败。
	// 返回副本是为了防止调用方改到内部切片；内容仍是 SkillEntry 值拷贝，Skill 指针仍共享。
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
