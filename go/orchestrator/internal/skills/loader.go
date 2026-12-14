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
func LoadSkill(reader io.Reader) (*Skill, error) {
	// Use a large buffer to support skills >64KB
	// 使用较大缓冲区以支持超过 64KB 的 skill
	// [SG2:go6.skills.loader-three-pass] 把一段字节变成 Skill：首行必须是 ---，扫到第二个 --- 为止算 frontmatter，剩余全部 TrimSpace 进 Content。
	// Enabled 在 Unmarshal 之前先置 true，否则 Go 零值会让所有技能默认关闭；YAML 里显式 enabled:false 才会覆盖。
	// 缺 version 补 1.0.0，正文为空直接报错；CalculateContentHash 覆盖含 frontmatter 的整份文件字节，但没有任何代码拿它做变更检测。
	// [SG2:go6.skills.frontmatter-only] 解析器不认目录约定，只认「第一行必须是 ---」，所以技能是扁平单文件而不是可组合的包。
	// scanner 上限 2MB（初始 64KB），单行超限即 scanner.Err，整份技能解析失败；正文之外的附属脚本、资源都没有加载机制。
	// 解析只在 gateway 启动时发生一次，Content 常驻内存到进程重启，改文件必须重启才生效。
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
func validateSkill(skill *Skill) error {
	if skill.Name == "" {
		// [SG2:go6.skills.name-version-loose] name 校验放行 A-Z，version 完全不校验格式：注册表的键从入口起就没有规范。
		// 于是 Code-Review 与 code-review 是两个不同 name，列表出现两条；请求侧按 name 精确匹配，大小写写错就是查不到。
		// 版本只补默认 1.0.0，v1、latest、1.0 都能入库，后续比较全部静默走偏，错要到比较时才发现。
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
func ParseVersion(version string) (major, minor, patch int) {
	// [SG2:go6.skills.version-scanf] 版本比较不是 semver，是 fmt.Sscanf 的三段整数近似：预发布、构建号、v 前缀全部丢失。
	// 1.2.3-beta 与 1.2.3 相等，1.2.3+build 也相等；v1.2.3 首字符不是数字，Sscanf 停在 0 处得到 (0,0,0)，比任何正常版本都小。
	// 后果是预发布版永远无法低于正式版；相等时 latest 用严格大于更新，谁先被 WalkDir 扫到谁当 latest。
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
func CompareVersions(a, b string) int {
	// [SG2:go6.skills.compare-callers] CompareVersions 自身只有三段整数比较，坑全在调用点：latest 指针与 Finalize 的降序排序都吃它的结果。
	// 相等返回 0，调用方一律用 > 0 判断，于是「相等」既不当更新也不当冲突，被静默跳过。
	// 换成真 semver 会同时改变 latest 的选择与 GetVersions 的顺序，不是只改一个函数。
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
