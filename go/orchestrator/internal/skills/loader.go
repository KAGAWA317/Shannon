/*
[CH05][导读] 全仓唯一懂「技能文件长什么样」的地方：它不管目录、不管重名、也不管谁调它，只负责把一段字节变成 Skill 或者报错。
 1. 角色：三段式扫描切出 frontmatter 与正文，validateSkill 补默认值并做最低限度校验，CalculateContentHash 给整份文件留指纹，ParseVersion 与 CompareVersions 凑出一套「看起来像 semver」的比较。
 2. 必看：LoadSkill（首行必须是 ---，扫到第二个 --- 为止算 frontmatter，剩余全部 TrimSpace 进 Content；Enabled 在 Unmarshal 之前先置 true，否则 Go 零值会让所有技能默认关闭）；validateSkill（只查 name 非空与字符集、正文非空，version 缺了补 1.0.0，格式对错完全不看）；ParseVersion（fmt.Sscanf 只认三段整数，v 前缀与预发布后缀静默丢弃，解析失败就是 0.0.0）；CalculateContentHash（哈希覆盖含 frontmatter 的整份文件字节，改一个空格就变，但没有任何代码拿它做变更检测）。
 3. 可跳过：从 CalculateContentHash 到 CompareVersions——一个四行的 sha256 调用加三次 cmp.Compare，没有任何分支；版本语义的坑全在 ParseVersion 里，上一条已经讲透。
 4. 上下游：上游 registry.go::loadFileLocked（ReadFile 之后把字节丢进来）→ 本文件 → 下游 registry.go（拿 Skill 去组 name@version 键，拿 ContentHash 建 entry）。
*/
package skills

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"

	"gopkg.in/yaml.v3"
)

// LoadSkill parses a Markdown file with YAML frontmatter.
// The file must start with "---", followed by YAML frontmatter,
// then another "---", and finally the markdown content.
// LoadSkill 解析带 YAML frontmatter 的 Markdown 文件。
// 文件必须以 "---" 开头，随后是 YAML frontmatter，
// 再接另一个 "---"，最后是 markdown 正文。
/*
[CH05][★核心] 解析器不认目录约定，只认「文件第一行必须是 ---」，技能因此是扁平文件而不是可组合的包。
 1. 机制：三次扫描——首行断言 ---、循环收集 frontmatter 到第二个 ---、剩余全部作为正文；正文 strings.TrimSpace 后存 Content，frontmatter 之外没有任何结构。
 2. 缓冲：scanner.Buffer 上限 2MB，单行超限即 scanner.Err，整份技能解析失败；注释写明这是为超过 64KB 的技能准备。
 3. 设计动机：单文件等于单技能，便于 git diff 与整体拷贝；代价是没有 Anthropic Agent Skills 那种「目录 + SKILL.md + 附属脚本」的渐进式披露能力，正文只能一次性整篇塞走。
 4. 落点：解析只在 gateway 启动时发生一次，之后 Content 常驻内存，直到进程重启才重读。
*/
func LoadSkill(reader io.Reader) (*Skill, error) {
	// Use a large buffer to support skills >64KB
	// 使用较大缓冲区以支持超过 64KB 的 skill
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	// Expect first line to be "---"
	// 期望第一行是 "---"
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return nil, fmt.Errorf("failed to read skill file: %w", err)
		}
		return nil, fmt.Errorf("skill file is empty")
	}

	firstLine := strings.TrimSpace(scanner.Text())
	if firstLine != "---" {
		return nil, fmt.Errorf("skill file must start with YAML frontmatter (---), got: %q", firstLine)
	}

	// Read YAML frontmatter until second "---"
	// 读取 YAML frontmatter，直到第二个 "---"
	var frontmatter bytes.Buffer
	foundEnd := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.TrimSpace(line) == "---" {
			foundEnd = true
			break
		}
		frontmatter.WriteString(line)
		frontmatter.WriteByte('\n')
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading frontmatter: %w", err)
	}

	if !foundEnd {
		return nil, fmt.Errorf("unterminated YAML frontmatter (missing closing ---)")
	}

	// Parse YAML frontmatter
	// Set Enabled=true as default before unmarshaling since Go's zero value is false
	// 解析 YAML frontmatter
	// 反序列化前先把 Enabled 默认设为 true，因为 Go 的零值是 false
	skill := Skill{Enabled: true}
	if err := yaml.Unmarshal(frontmatter.Bytes(), &skill); err != nil {
		return nil, fmt.Errorf("failed to parse YAML frontmatter: %w", err)
	}

	// Read remaining content as Markdown
	// 把剩余内容作为 Markdown 读取
	var content bytes.Buffer
	for scanner.Scan() {
		content.WriteString(scanner.Text())
		content.WriteByte('\n')
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading markdown content: %w", err)
	}

	skill.Content = strings.TrimSpace(content.String())

	// Validate required fields
	// 校验必填字段
	if err := validateSkill(&skill); err != nil {
		return nil, err
	}

	return &skill, nil
}

// validateSkill checks that required fields are present and applies defaults.
// validateSkill 检查必需字段是否存在并应用默认值。
/*
[CH05][!坑点] name 校验允许大写、version 完全不校验格式，注册表的键从入口起就失去了规范性。
 1. 条件与后果：isValidNameChar 放行 A-Z，于是 Code-Review 与 code-review 是两个不同 name，List 里出现两条；请求侧按 name 精确匹配，用户大小写写错就是 400 Unknown skill。
 2. 版本：validateSkill 只补默认 1.0.0，从不校验是否 semver，于是 v1、latest、1.0 都能入库，后续比较全部静默走偏。
 3. 业界对照：Anthropic Agent Skills 要求 name 为小写短横线且与目录名一致，Claude Code 的 skill 目录同样以目录名为准——名字即路由键，必须在入口规范化。
 4. 规避：校验处统一 ToLower 加正则 ^[a-z0-9][a-z0-9-_]*$，版本用严格 semver 解析并在加载期报错，而不是等到比较时才发现。
*/
func validateSkill(skill *Skill) error {
	if skill.Name == "" {
		return fmt.Errorf("skill name is required")
	}

	// Validate name format (alphanumeric, hyphens, underscores)
	// 校验 name 格式（字母数字、连字符、下划线）
	for _, r := range skill.Name {
		if !isValidNameChar(r) {
			return fmt.Errorf("skill name contains invalid character: %q (allowed: a-z, 0-9, -, _)", r)
		}
	}

	// Apply defaults
	// 应用默认值
	if skill.Version == "" {
		skill.Version = "1.0.0"
	}

	// Note: Enabled defaults to true (set before YAML unmarshal above).
	// Explicit "enabled: false" in YAML will override the default.
	// 注意：Enabled 默认为 true（在上面的 YAML 反序列化之前已设置）。
	// YAML 中显式写 "enabled: false" 会覆盖该默认值。

	if skill.Content == "" {
		return fmt.Errorf("skill content is empty")
	}

	return nil
}

// isValidNameChar returns true if the character is valid in a skill name.
// isValidNameChar 判断字符是否为 skill 名称中的合法字符。
func isValidNameChar(r rune) bool {
	return (r >= 'a' && r <= 'z') ||
		(r >= 'A' && r <= 'Z') ||
		(r >= '0' && r <= '9') ||
		r == '-' || r == '_'
}

// CalculateContentHash computes SHA256 hash of skill file content.
// CalculateContentHash 计算 skill 文件内容的 SHA256 哈希。
func CalculateContentHash(content []byte) string {
	hash := sha256.Sum256(content)
	return fmt.Sprintf("%x", hash)
}

// ParseVersion extracts major, minor, patch from a semver string.
// Returns (0, 0, 0) if parsing fails.
// ParseVersion 从 semver 字符串中解析 major、minor、patch。
// 解析失败时返回 (0, 0, 0)。
/*
[CH05][★核心] 版本比较不是 semver，是 fmt.Sscanf 的三段整数近似——预发布、构建号、v 前缀全部丢失。
 1. 语义：1.2.3-beta 解析成 (1,2,3)，与 1.2.3 相等；1.2.3+build 同样相等；v1.2.3 因首字符不是数字，Sscanf 停在 0 处，得到 (0,0,0)。
 2. 后果：CompareVersions 只比 major/minor/patch，预发布版永远无法低于正式版；latest 指针用严格大于更新，两个「相等」的版本谁先被 WalkDir 扫到谁当 latest，结果依赖文件名排序。
 3. 设计动机：省一个依赖，用 8 行换掉 golang.org/x/mod/semver；代价是版本语义只在「都写成 x.y.z」时成立。
 4. 规避：改用 semver.Compare，或在加载期拒绝非三段式版本，把错误提前到启动而不是留到比较。
*/
func ParseVersion(version string) (major, minor, patch int) {
	_, _ = fmt.Sscanf(version, "%d.%d.%d", &major, &minor, &patch)
	return
}

// CompareVersions returns:
//
//	-1 if a < b
//	 0 if a == b
//	 1 if a > b
//
// CompareVersions 返回：
// -1 表示 a < b
// 0 表示 a == b
// 1 表示 a > b
/*
[CH05][→下一站] 下一站：go/orchestrator/internal/skills/registry.go :: loadFileLocked | 跨边界字段变化：Skill{Name,Version} -> 复合键 name@version 与 name 双写
 1. 比较函数本身只有 12 行，真正的坑在调用点：latest 指针与 Finalize 的排序都吃它的结果。
 2. 往下看注册表怎么用这个比较结果决定谁是 latest，以及重复键为什么会中断整次遍历。
*/
func CompareVersions(a, b string) int {
	aMaj, aMin, aPat := ParseVersion(a)
	bMaj, bMin, bPat := ParseVersion(b)

	if c := cmp.Compare(aMaj, bMaj); c != 0 {
		return c
	}
	if c := cmp.Compare(aMin, bMin); c != 0 {
		return c
	}
	return cmp.Compare(aPat, bPat)
}
