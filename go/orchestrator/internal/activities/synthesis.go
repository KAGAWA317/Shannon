/*
[CH11][导读] 反思的「重写」不是新写的代码，而是复用综合（synthesis）那条路：同一个 activity 既做首次汇总，也做带反馈的重写，区别只在 context 里多没多三个键。
 1. 角色：把 N 份 agent 结果合成一份最终答案；被 reflection 复用时，额外把「上一版不行」写进 prompt 最前面。
 2. 必看：reflection_feedback 的注入点（prompt 的第一段）、max_tokens 的算法（请求体组装前的最后一处计算）、以及请求体里 allowed_tools 被清空这件事。
 3. 可跳过：templateUsed := false 往后的模板选择与 research 字数指令，那是综合质量调优，不是反思语义。
 4. 上下游：上游 patterns/reflection.go 的 activity 调用 → 本文件 → 下游 llm-service 的 POST /agent/query（跨进程，Go → Python）。
*/
package activities

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/formatting"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/interceptors"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/util"
	"go.temporal.io/sdk/activity"
	"go.uber.org/zap"
)

// sanitizeAgentOutput removes duplicate references from agent outputs
// to avoid sending the same URLs/citations twice (once in agent output, once in Available Citations)
// sanitizeAgentOutput 去掉 agent 输出里重复的引用，
// 避免同一个 URL/citation 出现两次（agent 输出一次、Available Citations 再一次）。
/*
[CH19][跳过] 此处到 `func preprocessAgentResults` 之前是文本清洗小工具（去代码围栏、抽 JSON、语言归一、低质行判断），阅读时直接跳过——它们只影响进模型前的文本干净程度。
 1. 值得带走一句：低质过滤会把没有信息量的套话行整行删掉，这是报告不出现大量废话的原因之一。
 2. 跳过不影响主链：这些函数没有分支会影响流程走向。
*/
func sanitizeAgentOutput(text string) string {
	// Filter out XML tool tags that may have leaked into agent responses
	// Include all known tool-calling tag patterns: search, query, search_query, web_fetch, web_search, tool
	// Use (?s) for dotall mode so .* matches across newlines (multi-line tool blocks)
	// 清掉可能漏进 agent response 里的 XML tool 标签；
	// 覆盖已知的各类 tool 调用标签：search、query、search_query、web_fetch、web_search、tool。
	// 用 (?s) 开启 dotall，使 .* 能跨行匹配（tool 块可能是多行的）。
	toolTagPattern := regexp.MustCompile(`(?s)<(search|query|search_query|web_fetch|web_search|tool)[^>]*>.*?</(search|query|search_query|web_fetch|web_search|tool)>`)
	text = toolTagPattern.ReplaceAllString(text, "")
	// Filter single/self-closing opening tags
	// 过滤单个/自闭合的起始标签
	singleTagPattern := regexp.MustCompile(`<(search|query|search_query|web_fetch|web_search|tool)[^>]*/?>`)
	text = singleTagPattern.ReplaceAllString(text, "")
	// Filter orphan closing tags (in case opening tag was already stripped or malformed)
	// 清掉孤立的闭合标签（起始标签可能已被剥离或本身格式不对）。
	closingTagPattern := regexp.MustCompile(`</(search|query|search_query|web_fetch|web_search|tool)>`)
	text = closingTagPattern.ReplaceAllString(text, "")

	lines := strings.Split(text, "\n")
	var result []string
	inSourcesSection := false

	urlPattern := regexp.MustCompile(`^https?://`)
	citationPattern := regexp.MustCompile(`^\[\d+\]\s+https?://`)

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Detect Sources section start
		// 识别 Sources 小节的起点
		if strings.HasPrefix(trimmed, "## Sources") || strings.HasPrefix(trimmed, "### Sources") {
			inSourcesSection = true
			continue
		}

		// Skip everything inside Sources section
		// Sources 小节内的内容全部跳过
		if inSourcesSection {
			// Check if we hit another major section (exit Sources)
			// 判断是否遇到另一个主要小节（离开 Sources）
			if strings.HasPrefix(trimmed, "##") && !strings.HasPrefix(trimmed, "## Sources") {
				inSourcesSection = false
			} else {
				continue
			}
		}

		// Skip bare URLs
		// 跳过裸 URL
		if urlPattern.MatchString(trimmed) {
			continue
		}

		// Skip citation lines like "[1] https://..."
		// 跳过形如 "[1] https://..." 的 citation 行
		if citationPattern.MatchString(trimmed) {
			continue
		}

		// Skip bullet points with only URLs
		// 跳过只有 URL 的列表项
		if strings.HasPrefix(trimmed, "- http") || strings.HasPrefix(trimmed, "* http") || strings.HasPrefix(trimmed, "• http") {
			continue
		}

		// Keep the line
		// 保留该行
		result = append(result, line)
	}

	return strings.TrimSpace(strings.Join(result, "\n"))
}

func extractFirstJSONResponse(text string) string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ""
	}

	// If markdown fences wrap the payload, prefer the fenced body first.
	// 若 payload 被 markdown 代码围栏包住，优先取围栏内的正文。
	if strings.HasPrefix(trimmed, "```") {
		parts := strings.SplitN(trimmed, "\n", 2)
		if len(parts) == 2 {
			fence := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(parts[0], "```")))
			if fence == "" || fence == "json" {
				body := strings.TrimSpace(parts[1])
				if before, ok := strings.CutSuffix(body, "```"); ok {
					trimmed = strings.TrimSpace(before)
				}
			}
		}
	}

	for i, ch := range trimmed {
		if ch != '{' && ch != '[' {
			continue
		}
		openChar := ch
		closeChar := byte(']')
		if openChar == '{' {
			closeChar = byte('}')
		}

		stack := []byte{byte(closeChar)}
		inString := false
		escaped := false
		for j := i + 1; j < len(trimmed); j++ {
			c := trimmed[j]
			if inString {
				if escaped {
					escaped = false
					continue
				}
				if c == '\\' {
					escaped = true
					continue
				}
				if c == '"' {
					inString = false
				}
				continue
			}
			switch c {
			case '"':
				inString = true
			case '{':
				stack = append(stack, '}')
			case '[':
				stack = append(stack, ']')
			default:
				if len(stack) > 0 && c == stack[len(stack)-1] {
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						return strings.TrimSpace(trimmed[i : j+1])
					}
				}
			}
		}
		break
	}

	return ""
}

// normalizeLanguage maps language codes to the full language name used in prompts
// normalizeLanguage 把语言代码映射成 prompt 里使用的完整语言名。
func normalizeLanguage(lang string) string {
	l := strings.ToLower(strings.TrimSpace(lang))
	switch l {
	case "zh", "zh-cn", "zh-hans", "zh-hant", "cn", "chinese":
		return "Chinese"
	case "en", "en-us", "en-gb", "english":
		return "English"
	case "ja", "jp", "japanese":
		return "Japanese"
	case "ko", "kr", "korean":
		return "Korean"
	case "ru", "russian":
		return "Russian"
	case "ar", "arabic":
		return "Arabic"
	case "es", "spanish":
		return "Spanish"
	case "fr", "french":
		return "French"
	case "de", "german":
		return "German"
	default:
		return ""
	}
}

// --- Result preprocessing (Phase 1 dedup + basic filtering) ---
// --- 结果预处理：第一阶段去重 + 基础过滤 ---
var (
	nonWordPattern = regexp.MustCompile(`[\p{P}\p{S}]+`)
	// Precise patterns to avoid false positives (complete phrases only)
	// 用精确的完整短语模式，避免误伤正常内容。
	noInfoPatterns = []string{
		// English: Access failures (complete phrases)
		// 英文：访问失败（完整短语）
		"unfortunately, i cannot access",
		"unfortunately, i am unable to access",
		"unfortunately, the domain",
		"cannot connect to host",
		"failed to fetch",
		"unable to access the website",
		"unable to retrieve",
		"could not access",
		"network connection error",
		"dns resolution failed",
		"name or service not known",
		"website is offline",
		"site is unavailable",
		"suggested alternatives",
		"would you like me to try",
		"shall i attempt",

		// English: No info found
		// 英文：未找到信息
		"i couldn't find",
		"no information available",
		"unable to find",
		"no results found",
		"couldn't locate",
		"not able to find",

		// Chinese: Access failures (complete phrases)
		// 中文：访问失败（完整短语）
		"不幸的是，我无法访问",
		"不幸的是，该域名",
		"无法访问该网站",
		"无法连接到",
		"dns解析失败",
		"域名解析失败",
		"网络连接错误",
		"网站可能离线",
		"网站不可用",
		"建议的替代方案",
		"您希望我尝试",
		"是否需要我",

		// Chinese: No info found
		// 中文：未找到信息
		"没有找到相关",
		"未找到",
		"无法找到",

		// Japanese: Access failures
		// 日文：访问失败
		"残念ながら、アクセスできません",
		"接続できません",
		"サイトが利用できません",

		// Japanese: No info found
		// 日文：未找到信息
		"見つかりませんでした",
		"情報が見つかりません",
	}
)

// similarityThresh is the Jaccard similarity threshold for deduplication.
// Raised from 0.85 to 0.92 to preserve more unique content.
// similarityThresh 是去重用的 Jaccard 相似度阈值；
// 从 0.85 提高到 0.92，以保留更多不重复的内容。
const similarityThresh = 0.92

func preprocessAgentResults(results []AgentExecutionResult, logger any) []AgentExecutionResult {
	if len(results) == 0 {
		return results
	}

	original := len(results)
	exact := deduplicateExact(results)
	near := deduplicateSimilar(exact, similarityThresh)
	filtered := filterLowQuality(near)

	// Log using zap directly for consistent structured logging
	// 直接用 zap 打日志，保证结构化日志风格一致
	zap.L().Info("Preprocessed agent results for synthesis",
		zap.Int("original_count", original),
		zap.Int("after_exact", len(exact)),
		zap.Int("after_similarity", len(near)),
		zap.Int("after_filter", len(filtered)),
	)

	return filtered
}

func deduplicateExact(results []AgentExecutionResult) []AgentExecutionResult {
	seen := make(map[string]bool, len(results))
	var out []AgentExecutionResult

	for _, r := range results {
		normalized := strings.TrimSpace(strings.ToLower(r.Response))
		if normalized == "" {
			continue
		}
		hash := sha256.Sum256([]byte(normalized))
		key := hex.EncodeToString(hash[:])
		if !seen[key] {
			seen[key] = true
			out = append(out, r)
		}
	}
	return out
}

func deduplicateSimilar(results []AgentExecutionResult, threshold float64) []AgentExecutionResult {
	var unique []AgentExecutionResult

	for _, candidate := range results {
		isDup := false
		cTokens := tokenize(candidate.Response)
		for _, existing := range unique {
			sTokens := tokenize(existing.Response)
			if jaccardSimilarity(cTokens, sTokens) > threshold {
				isDup = true
				break
			}
		}
		if !isDup {
			unique = append(unique, candidate)
		}
	}
	return unique
}

func tokenize(text string) map[string]bool {
	lower := strings.ToLower(text)
	clean := nonWordPattern.ReplaceAllString(lower, " ")
	tokens := strings.Fields(clean)
	out := make(map[string]bool, len(tokens))
	for _, t := range tokens {
		if t != "" {
			out[t] = true
		}
	}
	return out
}

func jaccardSimilarity(a, b map[string]bool) float64 {
	if len(a) == 0 && len(b) == 0 {
		return 0
	}
	intersection := 0
	union := len(a)
	for token := range b {
		if a[token] {
			intersection++
		} else {
			union++
		}
	}
	if union == 0 {
		return 0
	}
	return float64(intersection) / float64(union)
}

// filterLowQuality removes low-quality content at LINE level (not entire response)
// This preserves valuable content even when some lines contain error messages
// filterLowQuality 以行为单位剔除低质量内容，而不是丢掉整个 response；
// 这样即使部分行含报错信息，其余有价值内容仍能保留。
func filterLowQuality(results []AgentExecutionResult) []AgentExecutionResult {
	var filtered []AgentExecutionResult
	for _, r := range results {
		resp := strings.TrimSpace(r.Response)
		if !r.Success || resp == "" {
			continue
		}

		// Clean at line level instead of discarding entire response
		// 按行清理，而不是整段丢弃。
		cleaned := cleanLowQualityLines(resp)
		if strings.TrimSpace(cleaned) == "" {
			continue // Only skip if ENTIRE content is low-quality 注：仅当全部内容都是低质量时才跳过
		}

		r.Response = cleaned
		filtered = append(filtered, r)
	}
	return filtered
}

// cleanLowQualityLines removes lines that are PURELY error/no-info content
// Preserves lines that have error phrases but also contain useful information
// cleanLowQualityLines 只删掉纯粹是报错/无信息的行；
// 含报错短语但同时有有效信息的行会保留。
func cleanLowQualityLines(text string) string {
	lines := strings.Split(text, "\n")
	var cleanedLines []string

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Keep empty lines (preserve formatting)
		// 保留空行（保持格式）
		if trimmed == "" {
			cleanedLines = append(cleanedLines, line)
			continue
		}

		// Only filter if line is SHORT and PURELY an error message
		// 只有又短、又纯粹是报错的行才过滤。
		if isLinePurelyLowQuality(trimmed) {
			continue // Skip this line only 注：只跳过这一行
		}

		cleanedLines = append(cleanedLines, line)
	}

	return strings.Join(cleanedLines, "\n")
}

// isLinePurelyLowQuality returns true ONLY if line is:
// 1. Short (< 200 chars) AND
// 2. Contains error pattern AND
// 3. Does NOT contain substantive content indicators
// 仅当一行同时满足以下条件时，isLinePurelyLowQuality 才返回 true：
// 1. 足够短（< 200 字符）；
// 2. 命中报错模式；
// 3. 不含实质内容特征。
func isLinePurelyLowQuality(line string) bool {
	// Long lines likely have useful content even with error phrases
	// 长行即使含报错短语，也往往有可用内容。
	if len(line) > 200 {
		return false
	}

	lower := strings.ToLower(line)

	// Check for error patterns
	// 检查报错模式
	hasErrorPattern := false
	for _, p := range noInfoPatterns {
		if strings.Contains(lower, p) {
			hasErrorPattern = true
			break
		}
	}

	if !hasErrorPattern {
		return false
	}

	// Check for substantive content indicators (numbers, proper nouns, etc.)
	// If line has these, keep it even with error phrase
	// 检查是否存在实质内容特征（数字、专有名词等）。
	// 有这些特征就保留，哪怕同时含报错短语。
	substantiveIndicators := []string{
		":", "：", // likely has key-value content 注：可能含键值内容
		"$", "¥", "€", // currency 注：货币符号
		"%",           // percentage 注：百分比
		"http", "www", // URLs URL 注：URL 前缀
	}
	for _, ind := range substantiveIndicators {
		if strings.Contains(line, ind) {
			return false // Has substantive content, keep it 注：有实质内容，保留
		}
	}

	// Also check for numbers (dates, metrics, etc.)
	// 再检查是否含数字（日期、指标等）
	if numbersPattern.MatchString(line) {
		return false // Has numbers, likely has data 注：含数字，大概率有数据
	}

	return true // Purely an error message, safe to remove 注：纯粹是报错信息，可以安全删除
}

// numbersPattern matches 2+ digit numbers (for dates, metrics, etc.)
// numbersPattern 匹配两位及以上的数字（日期、指标等）。
var numbersPattern = regexp.MustCompile(`\d{2,}`)

func containsNoInfoPatterns(text string) bool {
	lower := strings.ToLower(text)
	for _, p := range noInfoPatterns {
		if strings.Contains(lower, p) {
			return true
		}
	}
	return false
}

// SynthesizeResults synthesizes results from multiple agents (baseline concatenation)
// SynthesizeResults 汇总多个 agent 的结果（基线实现为直接拼接）。
func SynthesizeResults(ctx context.Context, input SynthesisInput) (SynthesisResult, error) {
	// Emit synthesis start once for the simple (non-LLM) path
	// 简单（非 LLM）路径只在开始时发一次 synthesis 启动 event
	wfID := input.ParentWorkflowID
	// Fallback to context-provided parent_workflow_id for correlation
	// 回退到 context 提供的 parent_workflow_id 用于关联
	if wfID == "" && input.Context != nil {
		if v, ok := input.Context["parent_workflow_id"].(string); ok && v != "" {
			wfID = v
		}
	}
	if wfID == "" {
		if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
			wfID = info.WorkflowExecution.ID
		}
	}
	if wfID != "" {
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgCombiningResults(),
			Timestamp:  time.Now(),
		})
	}
	// Compute result without emitting completion here, then emit once
	// 先算出结果但不在此处发完成 event，最后统一发一次。
	res, err := simpleSynthesisNoEvents(ctx, input)
	if err != nil {
		return res, err
	}
	// Emit 3-event sequence for synthesis completion:
	// 1. LLM_OUTPUT (content) - shows synthesized result to user
	// 2. DATA_PROCESSING (summary) - shows token usage metadata
	// 3. DATA_PROCESSING (completion) - final status message "Final answer ready"
	// This ordering ensures content is visible before status changes to "ready"
	// synthesis 完成时按顺序发 3 个 event：
	// 1. LLM_OUTPUT（content）：把汇总结果展示给用户；
	// 2. DATA_PROCESSING（summary）：展示 token 用量等 metadata；
	// 3. DATA_PROCESSING（completion）：最终状态 "Final answer ready"。
	// 这个顺序保证内容先可见，状态再切到 "ready"。
	if wfID != "" {
		// Event 1: LLM_OUTPUT with final content (simple path)
		// Event 1：LLM_OUTPUT，携带最终内容（简单路径）
		payload := map[string]any{
			"tokens_used":          res.TokensUsed,
			"model_used":           res.ModelUsed,
			"provider":             res.Provider,
			"input_tokens":         res.InputTokens,
			"output_tokens":        res.CompletionTokens,
			"cost_usd":             res.CostUsd,
			"finish_reason":        res.FinishReason,
			"requested_max_tokens": res.RequestedMaxTokens,
		}

		// Include citations if available in context
		// context 里有 citation 就一并带上
		if input.Context != nil {
			if citations, ok := input.Context["citations"].([]map[string]any); ok && len(citations) > 0 {
				payload["citations"] = citations
			}
		}

		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventLLMOutput),
			AgentID:    "synthesis",
			Message:    truncateQuery(res.FinalResult, MaxSynthesisOutputChars),
			Payload:    payload,
			Timestamp:  time.Now(),
		})
		// Event 2: Lightweight tokens summary
		// Event 2：轻量的 token 用量摘要
		msgSummary := fmt.Sprintf("~%d tokens", res.TokensUsed)
		if res.ModelUsed != "" {
			msgSummary = fmt.Sprintf("Used %s (~%d tokens)", res.ModelUsed, res.TokensUsed)
		}
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    msgSummary,
			Timestamp:  time.Now(),
		})
		// Event 3: Synthesis completion status
		// Event 3：synthesis 完成状态
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgFinalAnswer(),
			Timestamp:  time.Now(),
		})
	}
	return res, nil
}

// WorkspaceMaterial represents a file read from the agent workspace.
// WorkspaceMaterial 表示从 agent workspace 读到的一个文件。
type WorkspaceMaterial struct {
	Path      string `json:"path"`
	Content   string `json:"content"`
	Truncated bool   `json:"truncated"`
}

// binaryExtensions are file extensions to skip when reading workspace files.
// binaryExtensions 列出读取 workspace 文件时需要跳过的二进制扩展名。
var binaryExtensions = map[string]bool{
	".png": true, ".jpg": true, ".jpeg": true, ".gif": true, ".bmp": true,
	".pdf": true, ".zip": true, ".tar": true, ".gz": true, ".bin": true,
	".exe": true, ".so": true, ".dylib": true, ".wasm": true,
}

// readWorkspaceFiles reads text files from a session workspace directory.
// Returns sorted materials with per-file and total size caps.
// Runs inside an activity (Go I/O) — NOT through Temporal history.
// readWorkspaceFiles 从 session 的 workspace 目录读取文本文件；
// 返回排序后的文件列表，并对单文件与总量做上限控制。
// 在 activity 内直接做 Go I/O，不走 Temporal history。
func readWorkspaceFiles(sessionDir string, maxTotalChars, maxPerFileChars int) []WorkspaceMaterial {
	if _, err := os.Stat(sessionDir); os.IsNotExist(err) {
		return nil
	}

	var materials []WorkspaceMaterial
	totalChars := 0

	filepath.WalkDir(sessionDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(path))
		if binaryExtensions[ext] {
			return nil
		}
		relPath, _ := filepath.Rel(sessionDir, path)
		if relPath == "" || strings.HasPrefix(relPath, "..") {
			return nil
		}
		if totalChars >= maxTotalChars {
			return filepath.SkipAll
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		content := string(data)
		truncated := false
		if len(content) > maxPerFileChars {
			content = content[:maxPerFileChars] + "..."
			truncated = true
		}
		if totalChars+len(content) > maxTotalChars {
			remaining := maxTotalChars - totalChars
			if remaining > 0 {
				content = content[:remaining] + "..."
				truncated = true
			} else {
				return filepath.SkipAll
			}
		}
		totalChars += len(content)
		materials = append(materials, WorkspaceMaterial{
			Path:      relPath,
			Content:   content,
			Truncated: truncated,
		})
		return nil
	})

	sort.Slice(materials, func(i, j int) bool {
		return materials[i].Path < materials[j].Path
	})
	return materials
}

// formatWorkspaceMaterials formats workspace files for inclusion in synthesis prompt.
// formatWorkspaceMaterials 把 workspace 文件格式化成可插入 synthesis prompt 的文本。
func formatWorkspaceMaterials(materials []WorkspaceMaterial) string {
	if len(materials) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Workspace Artifacts (files produced by agents)\n\n")
	for _, m := range materials {
		truncLabel := ""
		if m.Truncated {
			truncLabel = " [truncated]"
		}
		fmt.Fprintf(&b, "### File: %s%s\n```\n%s\n```\n\n", m.Path, truncLabel, m.Content)
	}
	return b.String()
}

// SynthesizeResultsLLM synthesizes results using the LLM service, with fallback to simple synthesis
// SynthesizeResultsLLM 调用 LLM service 做综合，失败时回退到简单拼接。
/*
[CH19][导读] 这个文件是终稿的生产车间：去重、降噪、选模板、拼提示、调模型，必要时退回本地拼装。
 1. 角色：所有研究结果的唯一出口，首稿与重写共用同一条路径。
 2. 必看：进入模型前的去重与低质过滤、模板选择失败时的回退、以及模型调用失败时的本地兜底。
 3. 可跳过：模板选择与字数指令那一段（前面章节已标注）、以及各类文本清洗小函数。
 4. 上下游：上游是研究 workflow 的结果集合与引用清单；下游是 LLM 服务的查询端点，以及格式化模块（把引用清单拼成来源段）。
*/
func SynthesizeResultsLLM(ctx context.Context, input SynthesisInput) (SynthesisResult, error) {
	// Use activity logger for Temporal correlation
	// 使用 activity logger，便于和 Temporal 关联
	activity.GetLogger(ctx).Info("Synthesizing results using LLM",
		"query", input.Query,
		"num_results", len(input.AgentResults),
	)
	// Use activity-scoped logger so logs appear in Temporal activity logs
	// 用 activity 级 logger，保证日志出现在 Temporal activity 日志里。
	logger := activity.GetLogger(ctx)
	// Use direct zap logger for detailed diagnostic fields (Temporal adapter strips zap fields)
	// 细节诊断字段改用原生 zap logger（Temporal adapter 会丢掉 zap 字段）。
	diagLogger := zap.L().With(zap.String("activity", "SynthesizeResultsLLM"))

	if len(input.AgentResults) == 0 {
		return SynthesisResult{}, fmt.Errorf("no agent results to synthesize")
	}

	input.AgentResults = preprocessAgentResults(input.AgentResults, logger)
	if len(input.AgentResults) == 0 {
		return SynthesisResult{}, fmt.Errorf("no agent results to synthesize")
	}
	hasDomainAnalysis := false
	for _, r := range input.AgentResults {
		if strings.EqualFold(strings.TrimSpace(r.Role), "domain_analysis") {
			hasDomainAnalysis = true
			break
		}
		agentID := strings.ToLower(strings.TrimSpace(r.AgentID))
		if strings.HasPrefix(agentID, "domain_analysis") {
			hasDomainAnalysis = true
			break
		}
	}

	// LLM-first; fallback to simple synthesis on any failure
	// 优先走 LLM，任何失败都回退到简单拼接综合

	// Emit synthesis start once at the beginning of the LLM attempt
	// 在 LLM 尝试开始时只发一次 synthesis 启动 event。
	wfID := input.ParentWorkflowID
	// Fallback to context-provided parent_workflow_id for correlation
	// 回退到 context 提供的 parent_workflow_id 用于关联
	if wfID == "" && input.Context != nil {
		if v, ok := input.Context["parent_workflow_id"].(string); ok && v != "" {
			wfID = v
		}
	}
	if wfID == "" {
		if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
			wfID = info.WorkflowExecution.ID
		}
	}
	if wfID != "" {
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgCombiningResults(),
			Timestamp:  time.Now(),
		})
	}

	// Extract context for role-aware synthesis
	// 提取 context，用于按 role 定制 synthesis
	role := ""
	contextMap := make(map[string]any)
	// Track citation payload size for diagnostics and save for later appending
	// 记录 citation payload 大小便于诊断，并留存以便后面追加。
	removedCitations := false
	removedCitationsChars := 0
	var savedCitations string // Save citations to append after synthesis 注：保存 citation，综合后再追加
	if input.Context != nil {
		// Extract role to apply role-specific prompts
		// 取出 role，以便套用对应角色的 prompt
		if r, ok := input.Context["role"].(string); ok {
			role = r
		}
		// Copy all context (includes prompt_params, language, etc.)
		// 复制全部 context（含 prompt_params、language 等）。
		maps.Copy(contextMap, input.Context)
		// Remove large duplicates from LLM prompt but save for post-processing
		// 从 LLM prompt 里去掉体积大的重复内容，但保留下来供后处理使用。
		if v, ok := contextMap["available_citations"]; ok {
			if s, ok := v.(string); ok {
				removedCitations = true
				removedCitationsChars = len([]rune(s))
				savedCitations = s // Save for later appending 注：留待后面追加
			}
			delete(contextMap, "available_citations")
		}
	}

	// Default to "large" tier for synthesis (user-facing quality critical),
	// but allow override via context["model_tier"] or "synthesis_model_tier" for cost optimization.
	// This centralized check ensures all workflows respect synthesis_model_tier without needing
	// to individually translate it to model_tier.
	// synthesis 默认用 "large" tier，因为直接面向用户、质量优先；
	// 但允许通过 context["model_tier"] 或 "synthesis_model_tier" 覆盖以降成本。
	// 这里集中判断一次，各 workflow 无需各自再把 synthesis_model_tier 翻译成 model_tier。
	if _, exists := contextMap["model_tier"]; !exists {
		// Check for synthesis_model_tier override (may be set by any workflow)
		// 检查 synthesis_model_tier 覆盖值（任何 workflow 都可能设置）。
		if tier, ok := contextMap["synthesis_model_tier"].(string); ok && strings.TrimSpace(tier) != "" {
			contextMap["model_tier"] = strings.ToLower(strings.TrimSpace(tier))
		} else {
			contextMap["model_tier"] = "large"
		}
	}

	// Build synthesis query that includes agent results
	// NOTE: This caps per-agent context included in the synthesis prompt.
	// For deep research (research-style synthesis), we allow a higher cap to preserve more details.
	// 构造包含各 agent 结果的 synthesis query。
	// 注意：这里对进入 synthesis prompt 的单个 agent 内容做了截断上限；
	// deep research 类综合会放宽上限，以保留更多细节。
	maxPerAgentChars := 4000

	var b strings.Builder

	// Include reflection feedback if present
	// 有 reflection 反馈就一并带上
	if input.Context != nil {
		/*
			[CH11][★核心] 反馈注入只有两行格式化：先写 IMPORTANT 行把 feedback 原样贴进去，再写「Previous response (needs improvement):」加上一版全文。
			 1. 机制：位置在「Please synthesize the following agent results for the query」之前，也就是模型先看到批评、再看到证据与要求；这是 prompt 工程里典型的「批评前置」。
			 2. 跨层变形：真正进 prompt 的是 Go 侧拼好的 query 文本——synthesis.go 读 context["reflection_feedback"] 后把它写进 query 首段；context 里的同名键 Python 侧不读（/agent/query 的 system prompt 走白名单，reflection_feedback 不在表里），改键名只会让 Go 侧那段拼接失效。
			 3. 语义边界：模型拿到的是「你的上一版有这些问题」加「上一版全文」，但拿不到「上一版为什么这么写」的推理过程——中间步骤在综合时就已经丢了。
			 4. 为什么这样设计：综合 activity 本来就无状态，靠 context 传一切；复用它可以省掉一条新的 activity 注册与一整套 prompt 维护成本。
		*/
		if feedback, ok := input.Context["reflection_feedback"].(string); ok && feedback != "" {
			fmt.Fprintf(&b, "IMPORTANT: The previous response needs improvement. Feedback: %s\n\n", feedback)
		}
		if prevResponse, ok := input.Context["previous_response"].(string); ok && prevResponse != "" {
			fmt.Fprintf(&b, "Previous response (needs improvement):\n%s\n\n", prevResponse)
		}
	}

	fmt.Fprintf(&b, "Please synthesize the following agent results for the query: %s\n\n", input.Query)

	// Add citation instructions for research workflows
	// Calculate minimum citations required (default to 6, clamp by available citations)
	// research 类 workflow 额外加 citation 指令；
	// 计算最少 citation 数（默认 6，并受可用 citation 数量限制）。
	minCitations := 6
	availableCitations := 0
	// Derive citation count from context if available
	// 若 context 里有 citation 数量，就从中取值
	if input.Context != nil {
		if v, ok := input.Context["citation_count"]; ok {
			switch t := v.(type) {
			case int:
				if t < minCitations {
					minCitations = t
				}
				availableCitations = t
			case int32:
				if int(t) < minCitations {
					minCitations = int(t)
				}
				availableCitations = int(t)
			case int64:
				if int(t) < minCitations {
					minCitations = int(t)
				}
				availableCitations = int(t)
			case float64:
				// JSON numbers may be float64; clamp safely
				// JSON 数字可能解析成 float64，这里安全地夹取
				if int(t) < minCitations {
					minCitations = int(t)
				}
				availableCitations = int(t)
			}
		} else if citationList, ok := input.Context["available_citations"].(string); ok && citationList != "" {
			// Fallback: count non-empty lines
			// 兜底：统计非空行数
			lines := strings.Split(citationList, "\n")
			count := 0
			for _, ln := range lines {
				if strings.TrimSpace(ln) != "" {
					count++
				}
			}
			if count > 0 && count < minCitations {
				minCitations = count
			}
			availableCitations = count
		}
	}
	if availableCitations > 0 && minCitations > availableCitations {
		minCitations = availableCitations
	}
	if availableCitations > 0 {
		if minCitations < 3 && availableCitations >= 3 {
			minCitations = 3
		}
	} else if minCitations < 3 {
		minCitations = 3 // Minimum floor for research synthesis 注：research synthesis 的下限
	}

	// Detect language from query for language matching
	// 从 query 判断语言，使输出保持同一语言
	queryLanguage := ""
	if input.Context != nil {
		if v, ok := input.Context["target_language"].(string); ok {
			if mapped := normalizeLanguage(v); mapped != "" {
				queryLanguage = mapped
			}
		}
	}
	if queryLanguage == "" {
		queryLanguage = detectLanguage(input.Query)
	}

	// Check if this is a language-retry with stronger emphasis
	// 判断是否为语言不匹配后的重试（需加强语气）
	forceLanguageMatch := false
	if input.Context != nil {
		if force, ok := input.Context["force_language_match"].(bool); ok {
			forceLanguageMatch = force
		}
	}

	// Build language instruction (stronger for retries)
	// 构造语言指令（重试时语气更强）
	var languageInstruction string
	if forceLanguageMatch {
		languageInstruction = fmt.Sprintf(
			"🚨 CRITICAL LANGUAGE REQUIREMENT 🚨\nYou MUST respond ENTIRELY in %s.\nThe user's query is in %s.\nDO NOT use English or any other language.\nDO NOT mix languages.\nEVERY sentence, heading, and word must be in %s.",
			queryLanguage, queryLanguage, queryLanguage,
		)
	} else {
		languageInstruction = fmt.Sprintf(
			"Respond in the same language as the user's query (detected: %s).",
			queryLanguage,
		)
	}

	// Check synthesis style (comprehensive vs. concise)
	// 判断 synthesis 风格（comprehensive 还是 concise）
	synthesisStyle := "concise"
	if input.Context != nil {
		if style, ok := input.Context["synthesis_style"].(string); ok && style != "" {
			synthesisStyle = style
		}
	}

	// Prepare optional organization guidance from research_areas
	// 按 research_areas 准备可选的报告组织指引。
	areasInstruction := ""
	var areas []string
	if input.Context != nil {
		if rawAreas, ok := input.Context["research_areas"]; ok && rawAreas != nil {
			// Accept []string or []interface{}
			// 兼容 []string 与 []interface{}
			switch t := rawAreas.(type) {
			case []string:
				areas = t
			case []any:
				for _, it := range t {
					if s, ok := it.(string); ok && strings.TrimSpace(s) != "" {
						areas = append(areas, s)
					}
				}
			}
			if len(areas) > 0 {
				// Provide explicit heading skeleton for the model to follow
				// 给出显式的标题骨架，让 model 照此组织内容。
				var sb strings.Builder
				sb.WriteString("## MANDATORY Research Area Coverage:\n")
				fmt.Fprintf(&sb, "You MUST create a subsection for EACH of the %d research areas below.\n", len(areas))
				sb.WriteString("Each subsection should be 250–400 words with inline citations.\n")
				sb.WriteString("Structure your Detailed Findings section with these exact headings:\n")
				for _, a := range areas {
					if strings.TrimSpace(a) != "" {
						sb.WriteString("### ")
						sb.WriteString(a)
						sb.WriteString("\n")
					}
				}
				sb.WriteString("\nDo NOT skip any research areas. Generate comprehensive content for ALL sections above.\n")
				areasInstruction = sb.String()
			}
		}
	}

	// Determine if this is a research-style synthesis
	// 判断是否属于 research 风格的 synthesis
	isResearch := false
	if strings.EqualFold(synthesisStyle, "comprehensive") || len(areas) > 0 {
		isResearch = true
	}
	if input.Context != nil {
		if util.GetContextBool(input.Context, "force_research") {
			isResearch = true
		}
		if _, ok := input.Context["enable_citations"]; ok {
			isResearch = true
		}
		if rm, ok := input.Context["research_mode"].(string); ok {
			if strings.TrimSpace(rm) != "" || strings.EqualFold(rm, "gap_fill") {
				isResearch = true
			}
		}
	}
	if isResearch {
		maxPerAgentChars = 30000
	}

	// Calculate target words for research synthesis
	// Deep Research 2.0: Increased multiplier to capture more intermediate findings
	// v2.1: Further increased to preserve more details from agent outputs
	// 估算 research synthesis 的目标字数。
	// Deep Research 2.0：放大系数，以纳入更多中间发现；
	// v2.1：再次上调，以保留更多 agent 输出的细节。
	targetWords := 2000
	if len(areas) > 0 {
		targetWords = len(areas) * 800 // 800 words per area for comprehensive coverage 注：每个 area 800 字，保证覆盖面
	}
	// Ensure minimum for comprehensive reports
	// 保证 comprehensive 报告的下限字数
	if targetWords < 3000 {
		targetWords = 3000
	}

	// Get available citations string
	// 取出可用 citations 字符串
	availableCitationsStr := ""
	if input.Context != nil {
		if citList, ok := input.Context["available_citations"].(string); ok {
			availableCitationsStr = citList
		}
	}

	// Check if Citation Agent is enabled (citations will be added separately)
	// Default: enabled - synthesis should NOT add inline citations, Citation Agent will handle it
	// This check is at the top level so it applies to both template and fallback modes
	// 检查 Citation Agent 是否启用（citation 由它单独补）。
	// 默认启用：此时 synthesis 不应自己加行内 citation，交给 Citation Agent 处理。
	// 该判断放在顶层，template 与 fallback 两种模式都受其约束。
	citationAgentEnabled := true
	if input.Context != nil {
		if v, ok := input.Context["enable_citation_agent"].(bool); ok {
			citationAgentEnabled = v
		}
	}

	// Try template-based synthesis (Phase 3: Template System)
	// 尝试基于 template 的 synthesis（阶段三：模板系统）
	/*
		[CH11][跳过] 从 `templateUsed := false` 到 `base := getenv("LLM_SERVICE_URL", ...)` 之前，是综合模板选择、research 字数指令、citation 指令拼装与 prompt 统计，属于综合质量调优的非主线逻辑，阅读时直接跳过。
		 1. 它做的事：按 context 里的 synthesis_template_override / 模板名 / isResearch 决定用哪份 prompt 骨架，再算 targetWords 与每个 agent 的截断上限（research 30000 字符、普通 4000 字符）。
		 2. 唯一与反思有关的副作用：research 风格会把 maxPerAgentChars 放大到 30000，于是重写时塞进 prompt 的证据更多、更贵。
		 3. 跳过它不影响理解反思：模板内容改了只是措辞不同，反馈注入的机制不变。
	*/
	templateUsed := false
	if input.Context != nil {
		templateName, explicit := SelectSynthesisTemplate(input.Context)
		logger.Info("Selected synthesis template",
			zap.String("template", templateName),
			zap.Bool("explicit", explicit),
			zap.Bool("isResearch", isResearch),
			zap.Bool("citationAgentEnabled", citationAgentEnabled),
		)

		// Check for verbatim template override first
		// 先检查是否有原文照搬的 template 覆盖值
		if override, ok := input.Context["synthesis_template_override"].(string); ok && override != "" {
			// User provided verbatim template text - use directly
			// 用户直接给了 template 原文，直接使用
			fmt.Fprintf(&b, "%s\n\n", override)
			templateUsed = true
			logger.Info("Using verbatim synthesis template override")
		} else if tmpl := LoadSynthesisTemplate(templateName, nil); tmpl != nil {
			// Try to render the template
			// Extract current date from context for temporal awareness
			// 尝试渲染 template；
			// 从 context 里取当前日期，让 model 具备时间感知。
			currentDate := ""
			if input.Context != nil {
				if d, ok := input.Context["current_date_human"].(string); ok && d != "" {
					currentDate = d
				} else if d, ok := input.Context["current_date"].(string); ok && d != "" {
					currentDate = d
				}
			}
			if currentDate == "" {
				currentDate = time.Now().UTC().Format("January 2, 2006")
			}

			var newsCount int
			if nc, ok := input.Context["news_count"].(int); ok {
				newsCount = nc
			} else if nc, ok := input.Context["news_count"].(float64); ok {
				newsCount = int(nc)
			}

			data := SynthesisTemplateData{
				Query:                input.Query,
				QueryLanguage:        queryLanguage,
				ResearchAreas:        areas,
				AvailableCitations:   availableCitationsStr,
				CitationCount:        availableCitations,
				MinCitations:         minCitations,
				LanguageInstruction:  languageInstruction,
				AgentResults:         "", // Agent results appended separately below 注：agent 结果稍后单独追加
				TargetWords:          targetWords,
				IsResearch:           isResearch,
				SynthesisStyle:       synthesisStyle,
				CitationAgentEnabled: citationAgentEnabled,
				CurrentDate:          currentDate,
				NewsCount:            newsCount,
			}

			rendered, err := RenderSynthesisTemplate(tmpl, data)
			if err != nil {
				logger.Warn("Failed to render synthesis template, using fallback",
					zap.String("template", templateName),
					zap.Error(err),
				)
			} else {
				fmt.Fprintf(&b, "%s\n\n", rendered)
				templateUsed = true
				logger.Info("Successfully rendered synthesis template",
					zap.String("template", templateName),
					zap.Int("rendered_length", len(rendered)),
				)
			}
		}
	}

	// Fallback: Use hardcoded prompt if no template was used
	// 兜底：没用上 template 时走硬编码 prompt
	if !templateUsed {
		logger.Debug("Using hardcoded synthesis prompt (no template)")

		// Define output structure based on synthesis style
		// (citationAgentEnabled already defined at top level)
		// 按 synthesis 风格定义输出结构；
		// citationAgentEnabled 已在顶层定义。
		outputStructure := ""
		// Citation instructions depend on whether Citation Agent is enabled
		// citation 指令取决于 Citation Agent 是否启用。
		citationInstr := "include inline citations"
		if citationAgentEnabled {
			citationInstr = "cite sources naturally (e.g., 'According to...')"
		}
		if synthesisStyle == "comprehensive" {
			// For deep research: comprehensive multi-section report (no Sources section; system appends it)
			// deep research：输出多章节的完整报告；不写 Sources 章节，由系统统一追加。
			targetWords := 1200
			if len(areas) > 0 {
				// Calculate target based on research areas (250-400 words per area)
				// 按 research area 数量估算目标（每个 area 约 250-400 词）。
				targetWords = len(areas) * 400
			}
			// Use explicit top-level headings and forbid copying instruction text into the answer
			// 使用明确的顶层标题，并禁止把指令文字抄进最终答案。
			outputStructure = fmt.Sprintf(`## Output Format (do NOT include this section in the final answer):

Use exactly these top-level headings in your response, and start your answer directly with "## Executive Summary" (do NOT include any instruction text):

## Executive Summary
## Detailed Findings
## Limitations and Uncertainties (ONLY if significant gaps/conflicts exist)

Section requirements:
- Executive Summary: 250–400 words; capture key insights and conclusions
- Detailed Findings: %d–%d words total; organize by research areas as subsections; cover ALL areas with roughly equal depth; %s; include quantitative data, timelines, key developments; discuss implications; address contradictions explicitly
- Limitations and Uncertainties: 100–150 words IF evidence is incomplete, contradictory, or outdated; OMIT this section entirely if findings are well-supported and comprehensive
`, targetWords, targetWords+600, citationInstr)
		} else {
			// Default: concise synthesis (no Sources section; system appends it)
			// 默认走精简综合；不写 Sources 章节，由系统统一追加。
			outputStructure = fmt.Sprintf(`## Output Format (do NOT include this section in the final answer):

Use exactly these top-level headings in your response, and start your answer directly with "## Executive Summary" (do NOT include any instruction text):

## Executive Summary
## Detailed Findings
## Limitations and Uncertainties (ONLY if significant gaps exist)

Section requirements:
- Executive Summary: 2–3 sentences; state findings confidently
- Detailed Findings: %s; state facts authoritatively
- Limitations and Uncertainties: OMIT entirely if findings are comprehensive and well-cited; include ONLY if evidence is genuinely insufficient or contradictory
`, citationInstr)
		}

		if isResearch {
			// Determine whether citations are available in context
			// 判断 context 里是否有可用 citation
			hasCitations := false
			if input.Context != nil {
				if v, ok := input.Context["available_citations"].(string); ok && strings.TrimSpace(v) != "" {
					hasCitations = true
				} else if v, ok := input.Context["citation_count"]; ok {
					switch t := v.(type) {
					case int:
						hasCitations = t > 0
					case int32:
						hasCitations = int(t) > 0
					case int64:
						hasCitations = int(t) > 0
					case float64:
						hasCitations = int(t) > 0
					}
				}
			}

			// Build dynamic checklist and citation guidance
			// When citationAgentEnabled=true, the Citation Agent will inject [n] markers after synthesis,
			// so we should NOT instruct the LLM to add inline citations manually.
			// 构造动态 checklist 与 citation 指引。
			// citationAgentEnabled=true 时，Citation Agent 会在 synthesis 之后注入 [n] 标记，
			// 因此不应再让 LLM 手工添加行内 citation。
			coverageExtra := ""
			if hasCitations && !citationAgentEnabled {
				coverageExtra = "    ✓ Each subsection includes ≥2 inline citations [n]\\n" +
					"    ✓ ALL claims supported by Available Citations (no fabrication)\\n" +
					"    ✓ Conflicting sources explicitly noted: \\\"[1] says X, [2] says Y\\\"\\n"
			} else if hasCitations && citationAgentEnabled {
				coverageExtra = "    ✓ ALL claims should be supported by the available research findings\\n" +
					"    ✓ Conflicting findings explicitly noted (citations will be added automatically)\\n"
			} else {
				coverageExtra = "    ✓ If no sources are available, do NOT fabricate citations; mark unsupported claims as \\\"unverified\\\"\\n"
			}

			citationGuidance := ""
			if hasCitations && !citationAgentEnabled {
				citationGuidance = fmt.Sprintf(`## Citation Integration:
    - Use inline citations [1], [2] for ALL factual claims that have supporting sources
    - Aim for AT LEAST %d inline citations IF sufficient relevant sources exist
    - Use ONLY the provided Available Citations and their existing indices [n]
    - DO NOT cite irrelevant sources just to meet a quota (e.g., don't cite competitors when researching a specific company)
    - If a research area lacks relevant citations, note explicitly: "Limited information available on [aspect]" rather than citing unrelated sources
    - DO NOT invent new citation numbers; if a claim lacks a matching citation, flag as "unverified"
    - Each unique URL gets ONE citation number only
    - Do NOT include a "## Sources" section; the system will append Sources automatically
`, minCitations)
			} else if hasCitations && citationAgentEnabled {
				citationGuidance = `## Citation Note:
    - Citations will be added automatically after synthesis based on your content.
    - Focus on presenting findings clearly; do NOT manually insert [n] citation markers.
    - Do NOT include a "## Sources" section; the system will append Sources automatically.
`
			} else {
				citationGuidance = `## Citation Guidance:
    - Do NOT fabricate citations.
    - If a claim lacks supporting sources, mark it as "unverified".
`
			}

			fmt.Fprintf(&b, `# Synthesis Requirements:

    IMPORTANT: Do NOT include any of the Synthesis Requirements, Output Format, or Coverage Checklist text in the final answer. The final answer must contain ONLY the report sections and their content. Begin your answer directly with "## Executive Summary".

	## Coverage Checklist (DO NOT STOP until ALL are satisfied):
	✓ Each of the %d research areas has a dedicated subsection (### heading)
	✓ Each subsection contains 250–400 words minimum
	✓ Executive Summary captures key insights (250–400 words)
%s    ✓ Response written in the SAME language as the query

    ## CRITICAL - Language Matching:
    %s
    The user's query is in %s. You MUST respond in the SAME language.
    DO NOT translate or switch to English unless the query is in English.

    %s

    ## Preserve Source Integrity:
    - Keep findings VERBATIM when referencing specific data/quotes
    - Synthesize patterns across sources, but don't paraphrase individual claims

    ## Quantitative Synthesis Requirements:
    - When data/numbers/metrics are available in agent results: CREATE MARKDOWN TABLES when appropriate
    - Tables should compare: size, growth rates, market share, performance metrics, costs, timelines
    - Include inline citations [n] for ALL data points in tables
    - If significant quantitative data exists but isn't tabulated, briefly note limitations: "Data not directly comparable due to..."
    - Prioritize specific numbers over vague descriptors (e.g., "$5.2B revenue" not "significant revenue")

    %s
    %s

	## Quality Standards:
	- State findings CONFIDENTLY and AUTHORITATIVELY when well-supported by citations
	- DO NOT add unnecessary cautious disclaimers (e.g., "we were unable to confirm", "at present we have not found") unless evidence is genuinely missing
	- Present well-cited facts as definitive conclusions, not tentative observations
	- Do NOT mention agents, tools, workflows, or internal retrieval; write directly to the user
	- If conflicting information exists, note explicitly: "Source [1] reports X, while [2] suggests Y"
	- Flag gaps ONLY when evidence is genuinely insufficient for a specific aspect: "No public data available on [specific aspect]"
	- If ALL research areas have comprehensive citations and findings: OMIT the "Limitations and Uncertainties" section entirely
	- NEVER fabricate or hallucinate sources
	- Ensure each inline citation directly supports the specific claim; prefer primary sources (publisher/DOI) over aggregators (e.g., Crossref, Semantic Scholar)

    `, len(areas), coverageExtra, languageInstruction, queryLanguage, citationGuidance, outputStructure, areasInstruction)
		} else {
			// Lightweight summarizer (non-research): no heavy structure or checklists
			// 轻量摘要（非 research）：不套重结构，也不给 checklist。
			fmt.Fprintf(&b, "# Synthesis Requirements:\n\n")
			fmt.Fprintf(&b, "%s\n", languageInstruction)
			fmt.Fprintf(&b, "Produce a concise, directly helpful answer. Avoid unnecessary headings.\n")
			fmt.Fprintf(&b, "Do not include a \"Sources\" section; the system appends sources if needed.\n\n")
		}

		// Include available citations if present (Phase 2.5 fix)
		// 有可用 citations 就一并带上（阶段 2.5 修复）
		if input.Context != nil {
			if citationList, ok := input.Context["available_citations"].(string); ok && citationList != "" {
				fmt.Fprintf(&b, "## Available Citations (use these in your synthesis):\n%s\n", citationList)
			}
		}
	} // End of !templateUsed fallback block 注：!templateUsed 兜底块结束

	if hasDomainAnalysis {
		fmt.Fprintf(&b, "## Domain Analysis Evidence Fusion:\n")
		fmt.Fprintf(&b, "The agent results include \"Domain Evidence\" from official company sources. This is PRIMARY EVIDENCE, NOT a coverage guide.\n\n")
		fmt.Fprintf(&b, "Rules:\n")
		fmt.Fprintf(&b, "- DO NOT replace concrete names/dates/numbers with vague summaries.\n")
		fmt.Fprintf(&b, "- When Domain Evidence provides specific information, use those EXACT details.\n")
		fmt.Fprintf(&b, "- If Domain Evidence conflicts with other sources, Domain Evidence wins (official > aggregator).\n")
		fmt.Fprintf(&b, "- Integrate into relevant sections; do NOT create a separate \"Domain Analysis\" section.\n\n")
	}

	// Configure maxAgents based on workflow type (must be after isResearch is determined)
	// 按 workflow 类型确定 maxAgents（必须在 isResearch 确定之后）。
	maxAgents := 6
	if isResearch || len(input.AgentResults) > 10 {
		// For research workflows or many agents, include all agents (up to 50)
		// to avoid losing intermediate synthesis results from React loops
		// research 类 workflow 或 agent 数量较多时，尽量纳入全部 agent（上限 50），
		// 避免丢掉 React 循环中产生的中间综合结果。
		maxAgents = 50
		logger.Info("Increased maxAgents for research synthesis",
			zap.Int("maxAgents", maxAgents),
			zap.Int("totalAgents", len(input.AgentResults)),
		)
	}

	// Read workspace files for swarm mode (Go I/O inside activity — not in Temporal history)
	// swarm 模式下读取 workspace 文件；I/O 在 activity 内完成，不进入 Temporal history。
	if input.SessionID != "" {
		if err := validateSessionID(input.SessionID); err != nil {
			diagLogger.Warn("Invalid session_id for workspace files, skipping", zap.Error(err))
		} else {
			baseDir := os.Getenv("SHANNON_SESSION_WORKSPACES_DIR")
			if baseDir == "" {
				baseDir = "/tmp/shannon-sessions"
			}
			sessionDir := filepath.Join(baseDir, input.SessionID)
			materials := readWorkspaceFiles(sessionDir, 50000, 10000)
			if len(materials) > 0 {
				formatted := formatWorkspaceMaterials(materials)
				b.WriteString(formatted)
				diagLogger.Info("Included workspace files in synthesis",
					zap.Int("file_count", len(materials)),
					zap.Int("total_chars", len(formatted)),
					zap.String("session_id", input.SessionID),
				)
			}
		}
	}

	fmt.Fprintf(&b, "Agent results (%d total):\n\n", len(input.AgentResults))

	// HITL: inject confirmed research plan if present (zero impact when absent)
	// HITL：若已有确认过的 research plan 就注入；没有则完全不产生影响。
	if input.Context != nil {
		if confirmedPlan, ok := input.Context["confirmed_plan"].(string); ok && confirmedPlan != "" {
			fmt.Fprintf(&b, "\n## User's Approved Research Direction:\n%s\n\n", confirmedPlan)
			fmt.Fprintf(&b, "Prioritize content aligned with the user's approved research direction above.\n\n")
		}
	}

	// Categorize agent results into three buckets:
	// 1. Domain Evidence (role=domain_analysis) - treated as primary official evidence, NOT synthesis
	// 2. Synthesis results (agent_id contains synthesis/synthesizer) - coverage guides
	// 3. Other individual agent outputs
	// 把 agent 结果分成三类：
	// 1. Domain Evidence（role=domain_analysis）：当作一手官方证据，不算 synthesis；
	// 2. synthesis 结果（agent_id 含 synthesis/synthesizer）：作为覆盖度参考；
	// 3. 其余单个 agent 的输出。
	var domainEvidenceResults []AgentExecutionResult
	var synthesisResults []AgentExecutionResult
	var otherResults []AgentExecutionResult

	for _, r := range input.AgentResults {
		if !r.Success || r.Response == "" {
			continue
		}
		// Domain Analysis evidence gets special treatment - NOT marked as (Synthesis)
		// Domain Analysis 证据单独处理，不打 (Synthesis) 标记。
		if strings.EqualFold(strings.TrimSpace(r.Role), "domain_analysis") {
			domainEvidenceResults = append(domainEvidenceResults, r)
		} else if strings.Contains(strings.ToLower(r.AgentID), "synthesis") ||
			strings.Contains(strings.ToLower(r.AgentID), "synthesizer") {
			synthesisResults = append(synthesisResults, r)
		} else {
			otherResults = append(otherResults, r)
		}
	}

	// Include Domain Evidence results FIRST (primary official evidence, NOT a coverage guide)
	// Domain Evidence 放在最前：它是一手官方证据，不是覆盖度参考。
	count := 0
	for _, r := range domainEvidenceResults {
		sanitized := sanitizeAgentOutput(r.Response)
		// Domain evidence gets triple space (high-value official content)
		// Domain evidence 给三倍篇幅：属高价值官方内容。
		maxDomainEvidenceChars := maxPerAgentChars * 3
		if len([]rune(sanitized)) > maxDomainEvidenceChars {
			sanitized = string([]rune(sanitized)[:maxDomainEvidenceChars]) + "..."
		}
		// Use "Domain Evidence" header - explicitly NOT "(Synthesis)" to avoid research_comprehensive.tmpl downweighting
		// 用 "Domain Evidence" 作为标题，刻意不写成 "(Synthesis)"，避免被 research_comprehensive.tmpl 降权。
		fmt.Fprintf(&b, "=== Domain Evidence: %s (Official Sources) ===\n%s\n\n", r.AgentID, sanitized)
		count++
		if count >= maxAgents {
			break
		}
	}

	// Include synthesis results second (these contain aggregated insights as coverage guides)
	// synthesis 结果放第二：其中是聚合后的洞察，用作覆盖度参考。
	for _, r := range synthesisResults {
		if count >= maxAgents {
			break
		}
		// Sanitize agent output to remove duplicate sources/citations
		// 清洗 agent 输出，去掉重复的 sources/citation
		sanitized := sanitizeAgentOutput(r.Response)
		// Apply length cap after sanitization (synthesis results get more space)
		// 清洗后再截断长度；synthesis 结果给的篇幅更大。
		maxSynthesisChars := maxPerAgentChars * 2 // Double the space for synthesis results 注：synthesis 结果给双倍篇幅
		if len([]rune(sanitized)) > maxSynthesisChars {
			sanitized = string([]rune(sanitized)[:maxSynthesisChars]) + "..."
		}
		fmt.Fprintf(&b, "=== Agent %s (Synthesis) ===\n%s\n\n", r.AgentID, sanitized)
		count++
	}

	// Then include individual agent outputs
	// 再纳入各个 agent 的输出
	for _, r := range otherResults {
		if count >= maxAgents {
			break
		}
		// Sanitize agent output to remove duplicate sources/citations
		// 清洗 agent 输出，去掉重复的 sources/citation
		sanitized := sanitizeAgentOutput(r.Response)
		// Apply length cap after sanitization
		// 清洗后再按长度截断
		if len([]rune(sanitized)) > maxPerAgentChars {
			sanitized = string([]rune(sanitized)[:maxPerAgentChars]) + "..."
		}
		fmt.Fprintf(&b, "=== Agent %s ===\n%s\n\n", r.AgentID, sanitized)
		count++
	}

	if count == 0 {
		logger.Warn("No successful agent results to synthesize")
		// Fallback: simple synthesis without emitting completion here; emit below
		// 兜底：走简单综合，完成 event 不在此处发，统一在下面发。
		res, err := simpleSynthesisNoEvents(ctx, input)
		if err != nil {
			return res, err
		}
		if wfID != "" {
			// Emit final synthesized content
			// 发出最终的综合内容
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventLLMOutput),
				AgentID:    "synthesis",
				Message:    truncateQuery(res.FinalResult, MaxSynthesisOutputChars),
				Payload: map[string]any{
					"tokens_used": res.TokensUsed,
				},
				Timestamp: time.Now(),
			})
			// Emit friendly summary with tokens
			// 发出带 token 用量的友好摘要
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventDataProcessing),
				AgentID:    "synthesis",
				Message:    MsgTokensUsed(),
				Timestamp:  time.Now(),
			})
			// Emit completion
			// 发出完成 event
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventDataProcessing),
				AgentID:    "synthesis",
				Message:    MsgFinalAnswer(),
				Timestamp:  time.Now(),
			})
		}
		return res, nil
	}

	// Use /agent/query to leverage role presets and proper model selection
	// 走 /agent/query，以复用 role preset 与正确的 model 选择逻辑。
	/*
		[CH11][!坑点] 重写用的是同一批 agentResults——没有新工具调用、没有新检索，只是把旧证据重新组织一遍；这意味着反思在原理上无法修复「查错了」的错误。
		 1. 触发条件：任何一次真正发生的重写（exploratory 的 0.9 阈值，或 MaxRetries=2 的调用方遇到短答案的 0.3 分）。
		 2. 静默后果：答案变得更长、更像报告，但事实错误照旧；对 research 这类任务，重写还会重排引用，所以代码里专门把反思放在 Citation Agent 之前，并留了「重写会丢引用」的注释。
		 3. 业界做法：真正的事后改进应当允许「带着批评重新检索」（self-refine 的工具增强变体），而不只是重写；否则质量上限就是第一次检索的质量。
		 4. 生产规避：把 reflection 定位成「格式与完整性修补」，不要写进质量 SLA；需要事实纠错时走 VerifyClaims 那条独立链路。
	*/
	base := getenv("LLM_SERVICE_URL", "http://llm-service:8000")

	// Calculate max_tokens for synthesis without a hard ceiling.
	// Increase allowance per agent to reduce risk of early stops.
	// Base: 10240, plus 2048 per agent result.
	// 估算 synthesis 的 max_tokens，不设硬上限；
	// 每个 agent 结果都额外给额度，降低提前截断的风险。
	// 基数 10240，每个 agent 结果再加 2048。
	/*
		[CH11][★核心] 重写的输出预算按 10240 + 2048×agent 数 计算，comprehensive 风格再抬到 50000 的下限——这是全仓最贵的一次单调用。
		 1. 机制：max_tokens 直接进请求体，llm-service 侧不再二次收敛（Python 的预算开关默认关闭，额度由 Go 编排层负责）；agent 越多，单次重写越贵。
		 2. 关键后果：一个 5 agent 的 research 任务，重写一次就是 20480 tokens 的输出额度；MaxRetries=2 只够一次重写（评估→重写→评估），所以最多一次这样的调用。
		 3. 状态落点：返回的 SynthesisResult 带回 TokensUsed / InputTokens / CompletionTokens / ModelUsed / Provider，reflection.go 再用这些字段补记账（inTok 为 0 时按 6:4 反推）。
		 4. 为什么这样设计：综合是最容易截断的一步，宁可多给额度也不要在报告中途停；代价是账单不可预测，只能靠事后看 token_usage 表。
	*/
	maxTokens := 10240 + (len(input.AgentResults) * 2048)
	// For deep research (comprehensive style), enforce a 50k floor before provider headroom clamp.
	// comprehensive 风格的 deep research 先保底 50k，再做 provider 的 headroom 收敛。
	if strings.EqualFold(synthesisStyle, "comprehensive") && maxTokens < 50000 {
		maxTokens = 50000
	}
	diagLogger.Info("Synthesis max_tokens calculated",
		zap.Int("agent_count", len(input.AgentResults)),
		zap.Int("max_tokens", maxTokens),
	)

	/*
		[CH11][→下一站] 请求体里 allowed_tools 被显式置空，agent_id 固定成 synthesis，context.mode 固定成 synthesis——这三处决定了重写「只写不查」。
		 1. 可观测性：这次调用在 llm-service 侧看起来和普通综合一模一样，没有任何 reflection 标记；要区分只能靠 Go 侧的 activity 名与 metadata.phase=reflection_synth。
		 2. 下一站：python/llm-service/llm_service/api/agent.py :: /agent/query | 跨边界字段变化：HTTP JSON {query,context,max_tokens,model_tier} -> Python QueryRequest；query（已含 IMPORTANT 段与上一版全文）变成最后一条 user message，context 里的 reflection_feedback 落在白名单外、不进 prompt。
	*/
	reqBody := map[string]any{
		"query":         b.String(),
		"context":       contextMap,
		"allowed_tools": []string{},  // Disable tools during synthesis - we only want formatting 注：synthesis 期间禁用 tool，只做格式化
		"agent_id":      "synthesis", // For observability 注：便于可观测
		"max_tokens":    maxTokens,   // Scale with agent count to avoid truncation 注：随 agent 数量放大，避免截断
	}

	// Explicitly set model_tier if present in context to avoid Python API defaulting to "small"
	// context 里有 model_tier 就显式传，避免 Python API 默认落到 "small"。
	if tierVal, ok := contextMap["model_tier"]; ok {
		if tierStr, ok := tierVal.(string); ok && tierStr != "" {
			reqBody["model_tier"] = tierStr
		}
	}

	// Pass model/provider override from context to synthesis request
	// (allows swarm experiments to use consistent model across all LLM calls)
	// 把 context 里的 model/provider 覆盖值透传给 synthesis request；
	// 便于 swarm 实验在所有 LLM 调用上保持同一 model。
	if mo, ok := contextMap["agent_model_override"].(string); ok && mo != "" {
		reqBody["model_override"] = mo
	}
	if po, ok := contextMap["agent_provider_override"].(string); ok && po != "" {
		reqBody["context"].(map[string]any)["provider_override"] = po
	}

	// If role is present, ensure it's in context
	// 有 role 时确保它进到 context 里
	if role != "" {
		reqBody["context"].(map[string]any)["role"] = role
		logger.Info("Synthesis using role-aware endpoint", zap.String("role", role))
	}

	// Add synthesis mode for observability
	// 打上 synthesis mode 便于可观测
	reqBody["context"].(map[string]any)["mode"] = "synthesis"

	// Debug prompt stats (approximate token estimate)
	// 调试用的 prompt 统计（近似 token 估算）
	promptStr := b.String()
	diagLogger.Info("Synthesis prompt stats",
		zap.Int("chars", len([]rune(promptStr))),
		zap.Int("approx_tokens", len([]rune(promptStr))/4),
		zap.Int("agent_results", len(input.AgentResults)),
		zap.Int("requested_max_tokens", maxTokens),
		zap.Bool("removed_available_citations_from_context", removedCitations),
		zap.Int("removed_citations_chars", removedCitationsChars),
	)

	buf, _ := json.Marshal(reqBody)
	url := base + "/agent/query"

	// Timeout based on research mode: deep research needs more time for large context
	// timeout 按研究模式区分：deep research context 大，需要更长时间。
	timeout := 180 * time.Second // Default: 3 minutes (non-research) 注：默认 3 分钟（非 research）
	if isResearch {
		timeout = 420 * time.Second // 7 minutes for research syntheses (increased from 5 to reduce fallback rate) 注：research synthesis 给 7 分钟（从 5 分钟上调，以降低回退率）
	}

	httpClient := &http.Client{
		Timeout:   timeout,
		Transport: interceptors.NewWorkflowHTTPRoundTripper(nil),
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(buf))
	if err != nil {
		logger.Warn("LLM synthesis: request build failed, falling back", zap.Error(err))
		return simpleSynthesis(ctx, input)
	}
	req.Header.Set("Content-Type", "application/json")
	if wfID != "" {
		req.Header.Set("X-Parent-Workflow-ID", wfID)
	}

	// fallback 统一回退：跑轻量 synthesis 并发出标准事件序列。
	// recovery 为 true 时先发 ErrorRecovery；withCitations 为 true 时在 payload 里带上 citations。
	/*
		[CH19][!避坑] 综合是一份报告的最后一公里，这里的原则是宁可给一份粗糙的，也不要给一个错误。
		 1. 模型调用超时、返回非成功状态、解析失败，全部走同一个本地兜底：把各 agent 的回答按标题拼起来，附上引用清单，仍然返回成功。
		 2. 意图很清楚：前面已经花掉几十次检索与模型调用，不能因为最后一次写作失败让整份研究归零。
		 3. 兜底会发一条恢复事件，前端能看到这是降级结果，而不是把拼装稿伪装成模型写的报告。
		 4. 避开的是全链最贵的一次失败：研究做完，报告没有。
	*/
	fallback := func(recovery bool, summaryMsg string, withCitations bool) (SynthesisResult, error) {
		if recovery && wfID != "" {
			// Emit fallback warning to SSE stream
			// 向 SSE 流发出回退告警
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventErrorRecovery),
				AgentID:    "synthesis",
				Message:    MsgSynthesisFallback(""), // helper 注：忽略实参，固定 "Summarizing results"
				Timestamp:  time.Now(),
			})
		}
		res, err := simpleSynthesisNoEvents(ctx, input)
		if err != nil {
			return res, err
		}
		// Append citations saved earlier (if any) to ensure Sources are preserved
		// 追加此前保存的 citation，确保 Sources 不丢
		if savedCitations != "" {
			res.FinalResult = formatting.FormatReportWithCitations(res.FinalResult, savedCitations)
		}
		// Emit standard 3-event sequence (fallback path)
		// 按标准 3 个 event 的顺序发出（回退路径）
		if wfID != "" {
			payload := map[string]any{
				"tokens_used": res.TokensUsed,
			}
			// Include citations if available (already in correct format from workflow)
			// 有 citation 就一并带上（workflow 给的格式已正确）
			if withCitations && input.CollectedCitations != nil {
				payload["citations"] = input.CollectedCitations
			}
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventLLMOutput),
				AgentID:    "synthesis",
				Message:    truncateQuery(res.FinalResult, MaxSynthesisOutputChars),
				Payload:    payload,
				Timestamp:  time.Now(),
			})
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventDataProcessing),
				AgentID:    "synthesis",
				Message:    summaryMsg,
				Timestamp:  time.Now(),
			})
			streaming.Get().Publish(wfID, streaming.Event{
				WorkflowID: wfID,
				Type:       string(StreamEventDataProcessing),
				AgentID:    "synthesis",
				Message:    MsgFinalAnswer(),
				Timestamp:  time.Now(),
			})
		}
		return res, nil
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		logger.Warn("LLM synthesis: HTTP error, falling back", zap.Error(err))
		return fallback(true, MsgTokensUsed(), false)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.Warn("LLM synthesis: non-2xx, falling back", zap.Int("status", resp.StatusCode))
		return fallback(true, MsgTokensUsed(), false)
	}

	// Parse /agent/query response format (read body for diagnostics)
	// 解析 /agent/query 的 response 格式；读原始 body 便于诊断。
	rawBody, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		logger.Warn("LLM synthesis: read body failed, falling back", zap.Error(readErr))
		return fallback(false, MsgSynthesisSummary(), true)
	}

	var out struct {
		Response   string         `json:"response"`
		Metadata   map[string]any `json:"metadata"`
		TokensUsed int            `json:"tokens_used"`
		ModelUsed  string         `json:"model_used"`
	}
	if err := json.Unmarshal(rawBody, &out); err != nil {
		logger.Warn("LLM synthesis: decode error, falling back",
			zap.Error(err),
			zap.String("raw", truncateForLog(string(rawBody), 2000)),
		)
		return fallback(true, MsgSynthesisSummary(), false)
	}

	if out.Response == "" {
		logger.Warn("LLM synthesis: empty response, falling back",
			zap.String("raw", truncateForLog(string(rawBody), 2000)),
		)
		return fallback(true, MsgSynthesisSummary(), false)
	}

	// Extract model info: prefer top-level model_used; fallback to metadata.model
	// 取 model 信息：优先顶层 model_used，缺失时回退到 metadata.model。
	model := out.ModelUsed
	if model == "" && out.Metadata != nil {
		if m, ok := out.Metadata["model"].(string); ok {
			model = m
		}
		// Also check allowed_tools to confirm role was applied
		// 再查 allowed_tools 确认 role 已生效
		if tools, ok := out.Metadata["allowed_tools"].([]any); ok && len(tools) > 0 {
			logger.Info("Role-aware synthesis applied", zap.Int("allowed_tools_count", len(tools)))
		}
	}

	logger.Info("Synthesis (role-aware LLM) completed",
		zap.Int("tokens_used", out.TokensUsed),
		zap.String("model", model),
		zap.String("role", role),
	)

	// Apply report formatting to ensure all citations appear in Sources
	// Use savedCitations (preserved before deletion) instead of input.Context
	// 套用报告格式化，确保所有 citation 都出现在 Sources 里；
	// 用删除前留存的 savedCitations，而不是 input.Context。
	finalResponse := out.Response
	if input.Context != nil {
		if tmpl, ok := input.Context["synthesis_template"].(string); ok && tmpl == "custom_workflows" {
			if extracted := extractFirstJSONResponse(finalResponse); extracted != "" {
				finalResponse = extracted
			}
		}
	}
	if savedCitations != "" {
		finalResponse = formatting.FormatReportWithCitations(finalResponse, savedCitations)
	}

	// Continuation fallback: if model stopped early and output looks incomplete, ask it to continue
	// This function is STRUCTURE-AGNOSTIC - it only checks for truncation signals,
	// not specific heading formats or per-section requirements (those belong in templates).
	// 续写兜底：model 提前停止且输出看起来不完整时，让它继续写。
	// 该函数不依赖具体结构：只看截断信号，
	// 不检查特定标题格式或分节要求（那些属于 template 的职责）。
	looksComplete := func(s string) bool {
		txt := strings.TrimSpace(s)
		if txt == "" {
			return false
		}
		runes := []rune(txt)
		last := runes[len(runes)-1]

		// Check for sentence-ending punctuation (ASCII + CJK)
		// 检查句末标点（ASCII 与中日韩标点）
		if last == '.' || last == '!' || last == '?' || last == '"' || last == ')' || last == ']' ||
			last == '。' || last == '！' || last == '？' || last == '』' || last == '」' {
			// Also check for incomplete phrases at the end
			// 再检查结尾是否有未写完的短语
			tail := strings.ToLower(txt)
			if len(tail) > 40 {
				tail = tail[len(tail)-40:]
			}
			bad := []string{" and", " or", " with", " to", " of", ":", "、", "と", "や", "の"}
			for _, b := range bad {
				if strings.HasSuffix(tail, b) {
					return false
				}
			}

			// Style-aware minimum length check (structure-agnostic)
			// Instead of checking specific headings, use total length thresholds
			// 按风格设定最小长度（与结构无关）：
			// 不检查具体标题，而是用总长度阈值判断。
			minLength := 1000 // Default: ~250 words 注：默认约 250 词
			if input.Context != nil {
				// Allow explicit override via context for custom templates
				// This takes highest precedence over style/area-based calculations
				// 允许通过 context 显式覆盖，适配自定义 template；
				// 其优先级高于按风格/area 推算的结果。
				if explicitMin, ok := input.Context["synthesis_min_length"]; ok {
					switch v := explicitMin.(type) {
					case int:
						minLength = v
					case int64:
						minLength = int(v)
					case float64:
						minLength = int(v)
					}
				} else {
					// Style-based defaults
					// 按风格给的默认值
					if style, ok := input.Context["synthesis_style"].(string); ok {
						switch style {
						case "comprehensive":
							minLength = 5000 // ~1250 words for deep research (raised from 3000) 注：deep research 约 1250 词（从 3000 上调）
						case "concise":
							minLength = 500 // ~125 words for concise mode 注：concise 模式约 125 词
						}
					}
					// If research areas are specified, scale minimum by area count
					// 指定了 research areas 时，按 area 数量缩放最小长度。
					if rawAreas, ok := input.Context["research_areas"]; ok && rawAreas != nil {
						var areaCount int
						switch t := rawAreas.(type) {
						case []string:
							areaCount = len(t)
						case []any:
							areaCount = len(t)
						}
						if areaCount > 0 {
							// ~800 chars per area minimum (~200 words, raised from 400)
							// 每个 area 至少约 800 字符（约 200 词，从 400 上调）。
							areaMin := areaCount * 800
							if areaMin > minLength {
								minLength = areaMin
							}
						}
					}
				}
			}

			// Check if response meets minimum length threshold
			// 检查响应是否达到最小长度阈值
			if len(runes) < minLength {
				return false
			}

			return true
		}

		// Ends with incomplete punctuation or mid-word
		// 结尾标点不完整或停在词中间
		return false
	}

	// Extract finish_reason and completion tokens (may be empty)
	// 取 finish_reason 与 completion tokens（可能为空）。
	finishReason := ""
	outputTokens := 0
	effectiveMaxCompletion := maxTokens
	if out.Metadata != nil {
		if fr, ok := out.Metadata["finish_reason"].(string); ok {
			if finishReason == "" {
				finishReason = fr
			}
		}
		if ot, ok := out.Metadata["output_tokens"].(float64); ok {
			outputTokens = int(ot)
		} else if ot, ok := out.Metadata["output_tokens"].(int); ok {
			outputTokens = ot
		}
		if emc, ok := out.Metadata["effective_max_completion"].(int); ok && emc > 0 {
			effectiveMaxCompletion = emc
		} else if emc, ok := out.Metadata["effective_max_completion"].(float64); ok && emc > 0 {
			effectiveMaxCompletion = int(emc)
		}
	}

	// Log continuation decision context
	// 记录续写判断的上下文
	diagLogger.Info("Synthesis continuation decision",
		zap.String("finish_reason", finishReason),
		zap.Int("completion_tokens", outputTokens),
		zap.Int("effective_max_completion", effectiveMaxCompletion),
		zap.Bool("looks_complete", looksComplete(finalResponse)),
	)

	// Trigger continuation if there's insufficient remaining capacity
	// Use adaptive threshold: min(25% of effective_max, 300 tokens absolute margin)
	// 剩余容量不足时触发续写；
	// 阈值取 min(effective_max 的 25%, 绝对余量 300 tokens)。
	minMargin := min(effectiveMaxCompletion/4, 300)
	remainingTokens := effectiveMaxCompletion - outputTokens

	if finishReason == "stop" && !looksComplete(finalResponse) && remainingTokens < minMargin {
		diagLogger.Info("Triggering synthesis continuation",
			zap.Int("completion_tokens", outputTokens),
			zap.Int("effective_max_completion", effectiveMaxCompletion),
			zap.Int("remaining_tokens", remainingTokens),
			zap.Int("min_margin", minMargin),
		)
		rs := []rune(finalResponse)
		start := 0
		if len(rs) > 2000 {
			start = len(rs) - 2000
		}
		excerpt := string(rs[start:])

		contQuery := "Continue the previous synthesis in the SAME language.\n" +
			"Instructions:\n" +
			"- Continue from the last sentence; do NOT repeat earlier content.\n" +
			"- Maintain the same headings and inline citation style.\n" +
			"- Output ONLY the continuation text (no preamble).\n\n" +
			"Previous excerpt:\n" + excerpt

		contMax := min(maxTokens/2, 4096)

		contBody, _ := json.Marshal(map[string]any{
			"query":         contQuery,
			"context":       contextMap,
			"allowed_tools": []string{},
			"agent_id":      "synthesis-continue",
			"max_tokens":    contMax,
		})

		creq, cerr := http.NewRequestWithContext(ctx, http.MethodPost, base+"/agent/query", bytes.NewReader(contBody))
		if cerr == nil {
			creq.Header.Set("Content-Type", "application/json")
			if wfID != "" {
				creq.Header.Set("X-Parent-Workflow-ID", wfID)
			}
			if cresp, cerr := httpClient.Do(creq); cerr == nil && cresp != nil && cresp.StatusCode >= 200 && cresp.StatusCode < 300 {
				defer cresp.Body.Close()
				var cdata struct {
					Success      bool           `json:"success"`
					Response     string         `json:"response"`
					TokensUsed   int            `json:"tokens_used"`
					ModelUsed    string         `json:"model_used"`
					Provider     string         `json:"provider"`
					FinishReason string         `json:"finish_reason"`
					Metadata     map[string]any `json:"metadata"`
				}
				if json.NewDecoder(cresp.Body).Decode(&cdata) == nil && cdata.Success {
					diagLogger.Info("Continuation succeeded",
						zap.Int("cont_tokens_used", cdata.TokensUsed),
						zap.String("cont_finish_reason", cdata.FinishReason),
					)
					finalResponse = strings.TrimRight(finalResponse, "\n") + "\n\n" + strings.TrimSpace(cdata.Response)
					if input.Context != nil {
						if citationList, ok := input.Context["available_citations"].(string); ok && citationList != "" {
							finalResponse = formatting.FormatReportWithCitations(finalResponse, citationList)
						}
					}
					out.TokensUsed += cdata.TokensUsed
					if cdata.FinishReason != "" {
						finishReason = cdata.FinishReason
					}
				}
			}
		}
	} else {
		diagLogger.Info("Continuation not triggered",
			zap.String("reason", func() string {
				if finishReason != "stop" {
					return "finish_reason_not_stop"
				}
				if looksComplete(finalResponse) {
					return "looks_complete"
				}
				return "budget_threshold"
			}()),
		)
	}

	// Extract usage metadata for event payload (finishReason, outputTokens, effectiveMaxCompletion already extracted above)
	// 为 event payload 取 usage metadata（finishReason、outputTokens、effectiveMaxCompletion 上面已取）。
	provider := ""
	inputTokens := 0
	costUsd := 0.0
	if out.Metadata != nil {
		if p, ok := out.Metadata["provider"].(string); ok {
			provider = p
		}
		if it, ok := out.Metadata["input_tokens"].(float64); ok {
			inputTokens = int(it)
		} else if it, ok := out.Metadata["input_tokens"].(int); ok {
			inputTokens = it
		}
		if cost, ok := out.Metadata["cost_usd"].(float64); ok {
			costUsd = cost
		}
	}

	// Emit 3-event sequence for synthesis completion:
	// 1. LLM_OUTPUT (content) - shows synthesized result to user
	// 2. DATA_PROCESSING (summary) - shows model and token usage metadata
	// 3. DATA_PROCESSING (completion) - final status message "Final answer ready"
	// This ordering ensures content is visible before status changes to "ready"
	// synthesis 完成时按顺序发 3 个 event：
	// 1. LLM_OUTPUT（内容）：向用户展示综合结果
	// 2. DATA_PROCESSING（摘要）：展示 model 与 token 用量元数据
	// 3. DATA_PROCESSING（完成）：最终状态消息 "Final answer ready"
	// 这个顺序保证内容先可见，状态再切到 "ready"
	if wfID != "" {
		// Event 1: LLM_OUTPUT with final content (LLM path)
		// Event 1：LLM_OUTPUT，携带最终内容（LLM 路径）
		payload := map[string]any{
			"tokens_used":          out.TokensUsed,
			"model_used":           model,
			"provider":             provider,
			"input_tokens":         inputTokens,
			"output_tokens":        outputTokens,
			"cost_usd":             costUsd,
			"finish_reason":        finishReason,
			"requested_max_tokens": maxTokens,
		}

		// Include citations if available (already in correct format from workflow)
		// 有 citation 就一并带上（workflow 给的格式已正确）
		if input.CollectedCitations != nil {
			payload["citations"] = input.CollectedCitations
			diagLogger.Info("Including citations in SSE event")
		}

		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventLLMOutput),
			AgentID:    "synthesis",
			Message:    truncateQuery(finalResponse, MaxSynthesisOutputChars),
			Payload:    payload,
			Timestamp:  time.Now(),
		})
		// Event 2: Synthesis summary with model and token usage (omit model if unknown)
		// 第 2 个 event：synthesis 摘要，带 model 与 token 用量（model 未知则省略）。
		summary := fmt.Sprintf("~%d tokens", out.TokensUsed)
		if model != "" && model != "unknown" {
			summary = fmt.Sprintf("Used %s (~%d tokens)", model, out.TokensUsed)
		}
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    summary,
			Timestamp:  time.Now(),
		})
		// Event 3: Synthesis completion status
		// Event 3：synthesis 完成状态
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgFinalAnswer(),
			Timestamp:  time.Now(),
		})
	}

	// Set default finish_reason if not already extracted
	// 若还没取到 finish_reason，就给默认值
	if finishReason == "" {
		finishReason = "stop"
	}

	// effectiveMaxCompletion, outputTokens already extracted above for continuation trigger
	// effectiveMaxCompletion 与 outputTokens 已在上面为续写判断取过。

	// Infer input tokens if not present in metadata
	// metadata 里没有 input token 时反推一个
	if inputTokens == 0 && out.TokensUsed > 0 && outputTokens > 0 {
		est := out.TokensUsed - outputTokens
		if est > 0 {
			inputTokens = est
		}
	}

	return SynthesisResult{
		FinalResult:            finalResponse,
		TokensUsed:             out.TokensUsed,
		FinishReason:           finishReason,
		RequestedMaxTokens:     maxTokens,
		CompletionTokens:       outputTokens,
		EffectiveMaxCompletion: effectiveMaxCompletion,
		InputTokens:            inputTokens,
		ModelUsed:              model,
		Provider:               provider,
		CostUsd:                costUsd,
	}, nil
}

// truncateForLog returns s truncated to max characters for safe logging
// truncateForLog 把字符串截到 max 字符，便于安全打日志。
func truncateForLog(s string, max int) string {
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max]) + "...(truncated)"
}

// simpleSynthesis concatenates successful agent outputs with light formatting
// simpleSynthesisNoEvents performs simple synthesis without emitting streaming events
// simpleSynthesis 把成功的 agent 输出做轻量格式化后拼接；
// simpleSynthesisNoEvents 是同一逻辑，但不发 streaming event。
func simpleSynthesisNoEvents(ctx context.Context, input SynthesisInput) (SynthesisResult, error) {
	// Use activity-scoped logger for consistency with Temporal activity logging
	// 用 activity 级 logger，与 Temporal activity 日志保持一致。
	logger := activity.GetLogger(ctx)
	logger.Info("Synthesizing results (simple)",
		zap.String("query", input.Query),
		zap.Int("num_results", len(input.AgentResults)),
	)

	if len(input.AgentResults) == 0 {
		return SynthesisResult{}, fmt.Errorf("no agent results to synthesize")
	}

	input.AgentResults = preprocessAgentResults(input.AgentResults, logger)
	if len(input.AgentResults) == 0 {
		return SynthesisResult{}, fmt.Errorf("no agent results to synthesize")
	}

	var resultParts []string
	totalTokens := 0
	totalInputTokens := 0
	totalOutputTokens := 0
	totalCacheReadTokens := 0
	totalCacheCreationTokens := 0
	totalCacheCreation1hTokens := 0
	var totalCostUsd float64
	var modelUsed string
	var provider string

	for _, result := range input.AgentResults {
		if result.Success && result.Response != "" {
			// Clean up raw outputs for better readability
			// 清理原始输出，便于阅读
			cleaned := cleanAgentOutput(result.Response)
			if cleaned != "" {
				resultParts = append(resultParts, cleaned)
				totalTokens += result.TokensUsed
				totalInputTokens += result.InputTokens
				totalOutputTokens += result.OutputTokens
				totalCacheReadTokens += result.CacheReadTokens
				totalCacheCreationTokens += result.CacheCreationTokens
				totalCacheCreation1hTokens += result.CacheCreation1hTokens

				// Capture model and provider from first successful agent
				// 从第一个成功的 agent 上取 model 与 provider。
				if modelUsed == "" && result.ModelUsed != "" {
					modelUsed = result.ModelUsed
				}
				if provider == "" && result.Provider != "" {
					provider = result.Provider
				}
			}
		}
	}

	if len(resultParts) == 0 {
		return SynthesisResult{}, fmt.Errorf("no successful agent results")
	}

	// Combine results and sanitize internal format markers
	// This prevents exposing internal design patterns to end users
	// 合并结果并清理内部格式标记；
	// 避免把内部设计细节暴露给最终用户。
	finalResult := strings.Join(resultParts, "\n\n")
	finalResult = sanitizeInternalFormat(finalResult)

	// Estimate cost if not already calculated
	// 尚未计算成本时估算一份
	if totalInputTokens > 0 && totalOutputTokens > 0 && modelUsed != "" {
		totalCostUsd = pricing.CostForSplitWithCache(modelUsed, totalInputTokens, totalOutputTokens,
			totalCacheReadTokens, totalCacheCreationTokens, totalCacheCreation1hTokens, provider)
	}

	logger.Info("Synthesis (simple) completed",
		zap.Int("total_tokens", totalTokens),
		zap.Int("input_tokens", totalInputTokens),
		zap.Int("output_tokens", totalOutputTokens),
		zap.Float64("cost_usd", totalCostUsd),
		zap.String("model", modelUsed),
		zap.String("provider", provider),
		zap.Int("successful_agents", len(resultParts)),
	)

	return SynthesisResult{
		FinalResult:      finalResult,
		TokensUsed:       totalTokens,
		InputTokens:      totalInputTokens,
		CompletionTokens: totalOutputTokens,
		ModelUsed:        modelUsed,
		Provider:         provider,
		CostUsd:          totalCostUsd,
		FinishReason:     "stop", // Simple synthesis always completes 注：简单综合一定会正常结束
	}, nil
}

// simpleSynthesis wraps simpleSynthesisNoEvents and emits a completion event
// simpleSynthesis 包装 simpleSynthesisNoEvents，并额外发出完成 event。
func simpleSynthesis(ctx context.Context, input SynthesisInput) (SynthesisResult, error) {
	res, err := simpleSynthesisNoEvents(ctx, input)
	if err != nil {
		return res, err
	}
	wfID := input.ParentWorkflowID
	if wfID == "" {
		if info := activity.GetInfo(ctx); info.WorkflowExecution.ID != "" {
			wfID = info.WorkflowExecution.ID
		}
	}
	if wfID != "" {
		// Emit synthesized content (simple path)
		// 发出综合后的内容（简单路径）
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventLLMOutput),
			AgentID:    "synthesis",
			Message:    truncateQuery(res.FinalResult, MaxSynthesisOutputChars),
			Payload: map[string]any{
				"tokens_used": res.TokensUsed,
			},
			Timestamp: time.Now(),
		})
		// Emit a simple summary with tokens
		// 发出带 token 用量的简单摘要
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgTokensUsed(),
			Timestamp:  time.Now(),
		})
		streaming.Get().Publish(wfID, streaming.Event{
			WorkflowID: wfID,
			Type:       string(StreamEventDataProcessing),
			AgentID:    "synthesis",
			Message:    MsgFinalAnswer(),
			Timestamp:  time.Now(),
		})
	}
	return res, nil
}

// cleanAgentOutput processes raw agent outputs to be more user-friendly
// cleanAgentOutput 把原始 agent 输出处理成更友好的形式。
func cleanAgentOutput(response string) string {
	// First, sanitize any leaked XML tool tags (covers fallback synthesis path)
	// 先清掉泄漏的 XML tool 标签（兜底 synthesis 路径也覆盖到）。
	response = sanitizeAgentOutput(response)

	// Try to parse as JSON array (common for web_search results)
	// 尝试按 JSON 数组解析（web_search 结果常见这种格式）。
	var results []map[string]any
	if err := json.Unmarshal([]byte(response), &results); err == nil && len(results) > 0 {
		// Format search results as a readable list (without header to avoid injection)
		// 把检索结果格式化成可读列表；不加标题，避免注入式内容混入。
		var formatted []string
		for i, result := range results {
			if i >= 5 { // Limit to top 5 results 注：最多取前 5 条结果
				break
			}
			title, _ := result["title"].(string)
			url, _ := result["url"].(string)
			if title != "" && url != "" {
				formatted = append(formatted, fmt.Sprintf("• %s\n  %s", title, url))
			}
		}
		if len(formatted) > 0 {
			// Return clean list without "Research findings:" header
			// This prevents intermediate formatting from appearing in final synthesis
			// 返回不带 "Research findings:" 标题的纯净列表；
			// 防止中间过程的格式化痕迹出现在最终 synthesis 里。
			return strings.Join(formatted, "\n")
		}
	}

	// Return as-is if not JSON or already clean text
	// 不是 JSON 或本身已是干净文本，就原样返回
	return response
}

// countInlineCitations counts unique inline citation references [n] in text.
// Returns the number of distinct citation numbers found.
// countInlineCitations 统计文本中不重复的行内 citation 标记 [n]；
// 返回出现过的不同 citation 编号数量。
func countInlineCitations(text string) int {
	re := regexp.MustCompile(`\[\d+\]`)
	matches := re.FindAllString(text, -1)
	// Deduplicate (same citation can appear multiple times)
	// 去重（同一个 citation 可能出现多次）
	seen := make(map[string]bool)
	for _, m := range matches {
		seen[m] = true
	}
	return len(seen)
}

// sanitizeInternalFormat removes internal format markers from fallback synthesis output.
// This prevents exposing internal design patterns (like "# PART 1 - RETRIEVED INFORMATION")
// to end users when LLM synthesis fails and falls back to simple concatenation.
// sanitizeInternalFormat 清理兜底 synthesis 输出里的内部格式标记；
// 当 LLM 综合失败、退化为简单拼接时，
// 避免把内部设计痕迹（如 "# PART 1 - RETRIEVED INFORMATION"）暴露给用户。
func sanitizeInternalFormat(text string) string {
	if text == "" {
		return text
	}

	lines := strings.Split(text, "\n")
	var result []string
	var currentSection []string
	sectionCount := 0

	// Patterns to detect and transform
	// 需要识别并转换的模式
	partPattern := regexp.MustCompile(`(?i)^#\s*PART\s*\d+\s*[-–—]\s*(RETRIEVED INFORMATION|NOTES|ANALYSIS|FINDINGS)`)
	sourcePattern := regexp.MustCompile(`(?i)^##\s*Source\s*\d+:\s*(https?://\S+)\s*[-–—]\s*(HIGH|MEDIUM|LOW)\s*RELEVANCE`)
	sourceSimplePattern := regexp.MustCompile(`(?i)^##\s*Source\s*\d+:\s*`)
	relevanceTagPattern := regexp.MustCompile(`\s*[-–—]\s*(HIGH|MEDIUM|LOW)\s*RELEVANCE\s*$`)

	flushSection := func() {
		if len(currentSection) > 0 {
			// Add section header for non-first sections
			// 非首个小节加分隔标题
			if sectionCount > 0 {
				result = append(result, "---")
				result = append(result, "")
			}
			result = append(result, currentSection...)
			currentSection = nil
			sectionCount++
		}
	}

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		// Skip internal PART headers entirely
		// 内部 PART 标题整行丢掉
		if partPattern.MatchString(trimmed) {
			flushSection()
			continue
		}

		// Transform "## Source N: URL - RELEVANCE" to cleaner format
		// 把 "## Source N: URL - RELEVANCE" 转成更清爽的格式。
		if sourcePattern.MatchString(trimmed) || sourceSimplePattern.MatchString(trimmed) {
			// Remove relevance tags and simplify
			// 去掉 relevance 标记并简化
			cleaned := relevanceTagPattern.ReplaceAllString(trimmed, "")
			// Keep the source header but cleaner
			// 保留 source 标题，但更干净
			if cleaned != trimmed {
				currentSection = append(currentSection, cleaned)
			} else {
				currentSection = append(currentSection, line)
			}
			continue
		}

		// Keep other lines as-is
		// 其余行原样保留
		currentSection = append(currentSection, line)
	}

	// Flush remaining section
	// 收尾输出剩余小节
	flushSection()

	// Join and clean up excessive blank lines
	// 拼接并清理多余空行
	output := strings.Join(result, "\n")

	// Remove more than 2 consecutive newlines
	// 把连续 3 个以上换行压成 2 个
	multiNewline := regexp.MustCompile(`\n{3,}`)
	output = multiNewline.ReplaceAllString(output, "\n\n")

	// Add a user-friendly header if the output doesn't start with a heading
	// 输出不是以标题开头时，补一个面向用户的标题。
	output = strings.TrimSpace(output)
	if output != "" && !strings.HasPrefix(output, "#") {
		// Detect language from content
		// 从内容判断语言
		header := "## Research Findings"
		if containsChinese(output) {
			header = "## 研究发现"
		} else if containsJapanese(output) {
			header = "## 調査結果"
		}
		output = header + "\n\n" + output
	}

	return output
}

// containsChinese checks if text contains Chinese characters
// containsChinese 判断文本中是否含中文字符。
func containsChinese(text string) bool {
	for _, r := range text {
		if r >= 0x4E00 && r <= 0x9FFF {
			return true
		}
	}
	return false
}

// containsJapanese checks if text contains Japanese-specific characters (hiragana/katakana)
// containsJapanese 判断文本中是否含日文假名等日文特有字符。
func containsJapanese(text string) bool {
	for _, r := range text {
		// Hiragana: 0x3040-0x309F, Katakana: 0x30A0-0x30FF
		// 平假名：0x3040-0x309F，片假名：0x30A0-0x30FF
		if (r >= 0x3040 && r <= 0x309F) || (r >= 0x30A0 && r <= 0x30FF) {
			return true
		}
	}
	return false
}
