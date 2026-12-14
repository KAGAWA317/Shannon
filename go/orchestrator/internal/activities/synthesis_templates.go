package activities

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"text/template"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"go.uber.org/zap"
)

// SynthesisTemplateData contains all variables available to synthesis templates.
// SynthesisTemplateData 包含 synthesis templates 可用的全部变量。
type SynthesisTemplateData struct {
	Query                string
	QueryLanguage        string
	ResearchAreas        []string
	AvailableCitations   string
	CitationCount        int
	MinCitations         int
	LanguageInstruction  string
	AgentResults         string
	TargetWords          int
	IsResearch           bool
	SynthesisStyle       string
	CitationAgentEnabled bool   // Whether Citation Agent post-processing is active 注：是否启用 Citation Agent 后处理
	CurrentDate          string // Current date for temporal reference (e.g., "January 7, 2026") 注：用于时间参考的当前日期（例如 "January 7, 2026"）
	NewsCount            int    // Number of news items for morning brief (0 = use template default) 注：morning brief 的新闻条数（0 表示使用 template 默认值）
}

// synthesisTemplateCache caches loaded templates for performance.
// synthesisTemplateCache cache 已加载的 template 以提升性能。
var (
	synthesisTemplateCache = make(map[string]*template.Template)
	synthesisTemplateMutex sync.RWMutex
)

// Default template directory - can be overridden via SYNTHESIS_TEMPLATES_DIR env var.
// 默认 template 目录 —— 可通过 SYNTHESIS_TEMPLATES_DIR env var 覆盖。
func getSynthesisTemplatesDir() string {
	if dir := os.Getenv("SYNTHESIS_TEMPLATES_DIR"); dir != "" {
		return dir
	}
	// Default path relative to working directory
	// 相对于工作目录的默认路径
	return "config/templates/synthesis"
}

// templateFuncs provides helper functions available in templates.
// templateFuncs 提供 template 内可用的辅助函数。
var templateFuncs = template.FuncMap{
	"add": func(a, b int) int { return a + b },
	"sub": func(a, b int) int { return a - b },
	"mul": func(a, b int) int { return a * b },
	"len": func(s any) int {
		switch v := s.(type) {
		case []string:
			return len(v)
		case string:
			return len(v)
		default:
			return 0
		}
	},
	"gt": func(a, b int) bool { return a > b },
	"lt": func(a, b int) bool { return a < b },
}

// SynthesisLogger is an interface for logging in synthesis templates.
// It accepts both zap.Logger and Temporal workflow loggers.
// SynthesisLogger 是 synthesis templates 中用于日志输出的 interface。
// 同时接受 zap.Logger 与 Temporal workflow logger。
type SynthesisLogger interface {
	Info(msg string, fields ...any)
	Warn(msg string, fields ...any)
	Debug(msg string, fields ...any)
}

// LoadSynthesisTemplate loads a synthesis template by name.
// It first checks the cache, then loads from disk if not cached.
// Returns nil if the template doesn't exist (caller should use fallback).
// logger can be nil if logging is not needed.
//
// IMPORTANT: Temporal Determinism Warning
// This function reads from the filesystem on cache miss. It is safe to call
// from Temporal ACTIVITY code (like SynthesizeResultsLLM), but must NOT be
// called directly from WORKFLOW code as filesystem access breaks determinism
// and would cause replay failures. The caching mitigates repeated disk reads.
// LoadSynthesisTemplate 按名称加载 synthesis template。
// 先查 cache，未命中时再从磁盘加载。
// template 不存在时返回 nil（调用方应使用 fallback）。
// 不需要日志时 logger 可为 nil。
//
// IMPORTANT: Temporal Determinism 警告
// 该函数在 cache 未命中时会读文件系统。可以在 Temporal ACTIVITY 代码中安全调用
// （例如 SynthesizeResultsLLM），但绝不能直接在 WORKFLOW 代码中调用，
// 因为文件系统访问会破坏 determinism 并导致 replay 失败。
// cache 可减少重复的磁盘读取。
func LoadSynthesisTemplate(name string, logger *zap.Logger) *template.Template {
	// Check cache first
	// 先查 cache。
	synthesisTemplateMutex.RLock()
	if tmpl, ok := synthesisTemplateCache[name]; ok {
		synthesisTemplateMutex.RUnlock()
		return tmpl
	}
	synthesisTemplateMutex.RUnlock()

	// Load from disk
	// 从磁盘加载。
	dir := getSynthesisTemplatesDir()

	// Load base template first
	// 先加载 base template。
	basePath := filepath.Join(dir, "_base.tmpl")
	namedPath := filepath.Join(dir, name+".tmpl")

	// Check if files exist
	// 检查文件是否存在。
	if _, err := os.Stat(namedPath); os.IsNotExist(err) {
		if logger != nil {
			logger.Debug("Synthesis template not found", zap.String("name", name), zap.String("path", namedPath))
		}
		return nil
	}

	// Create template with base + named
	// 创建由 base 与 named 组合的 template。
	tmpl := template.New(name).Funcs(templateFuncs)

	// Parse base template if it exists
	// base template 存在则解析。
	if _, err := os.Stat(basePath); err == nil {
		baseContent, err := os.ReadFile(basePath)
		if err != nil {
			if logger != nil {
				logger.Warn("Failed to read base template", zap.Error(err))
			}
		} else {
			if _, err := tmpl.Parse(string(baseContent)); err != nil {
				if logger != nil {
					logger.Warn("Failed to parse base template", zap.Error(err))
				}
			}
		}
	}

	// Parse named template
	// 解析 named template。
	namedContent, err := os.ReadFile(namedPath)
	if err != nil {
		if logger != nil {
			logger.Warn("Failed to read synthesis template", zap.String("name", name), zap.Error(err))
		}
		return nil
	}

	if _, err := tmpl.Parse(string(namedContent)); err != nil {
		if logger != nil {
			logger.Warn("Failed to parse synthesis template", zap.String("name", name), zap.Error(err))
		}
		return nil
	}

	// Cache for future use
	// 缓存起来供后续使用。
	synthesisTemplateMutex.Lock()
	synthesisTemplateCache[name] = tmpl
	synthesisTemplateMutex.Unlock()

	if logger != nil {
		logger.Info("Loaded synthesis template", zap.String("name", name))
	}

	return tmpl
}

// RenderSynthesisTemplate renders a synthesis template with the given data.
// Returns rendered string and nil error on success.
// Returns empty string and error if rendering fails.
// RenderSynthesisTemplate 用给定 data 渲染 synthesis template。
// 成功时返回渲染结果与 nil error。
// 渲染失败时返回空字符串与 error。
func RenderSynthesisTemplate(tmpl *template.Template, data SynthesisTemplateData) (string, error) {
	if tmpl == nil {
		return "", fmt.Errorf("template is nil")
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("failed to render template: %w", err)
	}

	return buf.String(), nil
}

// SelectSynthesisTemplate determines which template to use based on context.
// Returns template name and whether it was explicitly specified.
//
// Selection priority:
// SelectSynthesisTemplate 依据 context 决定使用哪个 template。
// 返回 template 名称，以及它是否由调用方显式指定。
//
// 选择优先级：
// 1. context["synthesis_template"] - explicit template name
// 2. context["workflow_type"] == "research" -> research_comprehensive
// 3. context["force_research"] == true -> research_comprehensive
// 4. context["force_swarm"] == true -> swarm_default
// 5. context["synthesis_style"] == "comprehensive" -> research_comprehensive
// 6. context["synthesis_style"] == "concise" -> research_concise
// 7. len(research_areas) > 0 -> research_comprehensive
// 8. Default -> normal_default
func SelectSynthesisTemplate(context map[string]any) (templateName string, explicit bool) {
	if context == nil {
		return "normal_default", false
	}

	// 1. Explicit template specification
	// 1. 显式指定 template。
	if name, ok := context["synthesis_template"].(string); ok && name != "" {
		return name, true
	}

	// 2. Workflow type
	// 2. 按 workflow type。
	// [SG2:go6.synth.template-ladder] 模板选择是第一命中即返回的固定阶梯：显式 synthesis_template > workflow_type 为 research > force_research > force_swarm > synthesis_style > research_areas > normal_default。
	// 顺序本身就是语义：workflow_type 是 research 时第二级就返回，同一上下文再设 force_swarm 也拿不到 swarm_default，style 的 comprehensive/concise 同样被前两级压住。
	// explicit 只有第一级为 true，其余全 false：调用方分不清「自己指定的综合版」与「按类型或风格推出来的综合版」，日志里两者一模一样。
	if wfType, ok := context["workflow_type"].(string); ok && wfType == "research" {
		return "research_comprehensive", false
	}

	// 3. Force research flag (handles both bool and string "true" from proto)
	// 3. force research 标志（兼容 proto 传来的 bool 与字符串 "true"）。
	if util.GetContextBool(context, "force_research") {
		return "research_comprehensive", false
	}

	// 4. Swarm workflow
	// 4. swarm workflow 标志。
	if util.GetContextBool(context, "force_swarm") {
		return "swarm_default", false
	}

	// 5-6. Synthesis style
	// 5-6. synthesis style 选择。
	if style, ok := context["synthesis_style"].(string); ok {
		switch style {
		case "comprehensive":
			return "research_comprehensive", false
		case "concise":
			return "research_concise", false
		}
	}

	// 7. Research areas presence
	// 7. 是否存在 research areas。
	// [SG2:go6.synth.research-areas-fallback] 这一级只看 research_areas 键是否存在、且能落成 []string 或 []any 的非空切片，元素内容一概不校验，命中就返回综合版。
	// 别的形态一律漏到默认：单个字符串、[]map[string]any、typed nil 切片都拿不到 research_comprehensive；反过来普通任务只要带了领域列表也会被当成研究。
	// 判定与领域真实语义无关，所以「有研究领域就是研究任务」只在这两种切片类型下成立。
	if rawAreas, ok := context["research_areas"]; ok && rawAreas != nil {
		switch t := rawAreas.(type) {
		case []string:
			if len(t) > 0 {
				return "research_comprehensive", false
			}
		case []any:
			if len(t) > 0 {
				return "research_comprehensive", false
			}
		}
	}

	// 8. Default
	// 8. 默认。
	return "normal_default", false
}

// ClearSynthesisTemplateCache clears the template cache (useful for testing or hot-reload).
// ClearSynthesisTemplateCache 清空 template cache（便于 testing 或 hot-reload）。
func ClearSynthesisTemplateCache() {
	synthesisTemplateMutex.Lock()
	synthesisTemplateCache = make(map[string]*template.Template)
	synthesisTemplateMutex.Unlock()
}
