package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
)

// MemoryExtractInput is the input for the ExtractMemoryActivity.
// MemoryExtractInput 是 ExtractMemoryActivity 的输入。
type MemoryExtractInput struct {
	UserID           string `json:"user_id"`
	TenantID         string `json:"tenant_id"`
	SessionID        string `json:"session_id"`
	Query            string `json:"query"`
	Result           string `json:"result"`
	ParentWorkflowID string `json:"parent_workflow_id"`
}

// MemoryExtractResult is the output of the ExtractMemoryActivity.
// MemoryExtractResult 是 ExtractMemoryActivity 的输出。
type MemoryExtractResult struct {
	Extracted  bool   `json:"extracted"`
	FilePath   string `json:"file_path,omitempty"`
	SkipReason string `json:"skip_reason,omitempty"`
}

type memoryTriple struct {
	H string `json:"h"`
	R string `json:"r"`
	T string `json:"t"`
}

type memoryTripleRecord struct {
	H   string `json:"h"`
	R   string `json:"r"`
	T   string `json:"t"`
	Src string `json:"src"`
	Ts  string `json:"ts"`
}

// memoryIndexMu serializes MEMORY.md read-dedupe-write operations to prevent corruption.
// memoryIndexMu 串行化 MEMORY.md 的 read-dedupe-write 操作，防止写坏文件。
var memoryIndexMu sync.Mutex

// safePathRe only allows lowercase alphanumeric, hyphens, underscores, and dots.
// safePathRe 只允许小写字母数字、连字符、下划线和点号。
var safePathRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*\.md$`)

// validUserID validates user IDs before they are used for filesystem paths.
// validUserID 在 user ID 被用作文件系统 path 之前做校验。
func validUserID(userID string) error {
	// [SG2:go6.memory.index-mutex] 这把锁只串行化本进程的读-改-写，而 MEMORY.md 是共享文件：多副本同时抽同一个用户的记忆，就是两个进程各自读旧索引、各自追加、后写的把先写的盖掉。
	// 注释说 atomically，实现是 os.WriteFile 先截断再写，不是临时文件加 rename；进程在中间被杀就留下半个文件，解析时残缺段会被当成正常条目继续用。
	if userID == "" {
		return fmt.Errorf("empty user_id")
	}
	if len(userID) > 128 {
		return fmt.Errorf("user_id exceeds maximum length of 128")
	}
	for _, ch := range userID {
		if (ch >= '0' && ch <= '9') ||
			(ch >= 'A' && ch <= 'Z') ||
			(ch >= 'a' && ch <= 'z') ||
			ch == '-' ||
			ch == '_' {
			continue
		}
		return fmt.Errorf("user_id contains invalid character: %q", ch)
	}
	if userID == "." || userID == ".." || strings.HasPrefix(userID, ".") || strings.Contains(userID, "..") {
		return fmt.Errorf("user_id cannot contain path traversal characters")
	}
	return nil
}

// ExtractMemoryActivity calls the LLM to extract key findings from a task result
// and writes them to the user's /memory directory. Best-effort: never returns error.
// ExtractMemoryActivity 调用 LLM 从 task result 中抽取关键发现，
// 写入该用户的 /memory 目录。Best-effort：永不返回 error。
func ExtractMemoryActivity(ctx context.Context, input MemoryExtractInput) (*MemoryExtractResult, error) {
	// [SG2:go6.memory.file-overview] 这个文件是用户长期记忆的全部写入逻辑，产出却是用户目录下的 markdown：一个内容文件、一个 JSONL 三元组文件、一个 MEMORY.md 索引，全程 best-effort、永不返回 error。
	// 三道前置闸门（开关、user_id 合法性、结果不足 500 字节）任一不过就 skip；模型给的 suggested_path 当不可信输入处理，索引有 50 条上限。
	logger := activity.GetLogger(ctx)

	skip := func(reason string) (*MemoryExtractResult, error) {
		logger.Info("memory.extraction.skip", "reason", reason, "user_id", input.UserID)
		return &MemoryExtractResult{Extracted: false, SkipReason: reason}, nil
	}

	// Guard: feature gate
	// 前置校验：功能开关
	if os.Getenv("USER_MEMORY_ENABLED") != "1" {
		return skip("disabled")
	}

	// Guard: no user or short result
	// 前置校验：无 user 或结果过短
	if input.UserID == "" {
		return skip("no_user_id")
	}
	if err := validUserID(input.UserID); err != nil {
		logger.Warn("memory.extraction.invalid_user_id", "user_id", input.UserID, "error", err)
		return skip("invalid_user_id")
	}
	// [SG2:go6.memory.byte-gates] 进模型前有两道按字节算的门：结果不足 500 字节直接跳过（中文约 167 字就算够长），超过 4000 字节按字节切；切点落在多字节字符中间会产生非法 UTF-8，编码后模型看到替换符。
	// query 另按 1000 字节截断，Python 侧再按字符截一次，真正生效的是更小的那个；长报告后半段永远不进抽取，而这种丢失不体现在任何返回字段里。
	if len(input.Result) < 500 {
		return skip("short_result")
	}

	// Call LLM service /memory/extract
	// 调用 LLM service 的 /memory/extract
	llmServiceURL := getenv("LLM_SERVICE_URL", "http://llm-service:8000")
	extractURL := fmt.Sprintf("%s/memory/extract", llmServiceURL)

	// Truncate to control cost
	// 截断以控制 cost
	query := input.Query
	if len(query) > 1000 {
		query = query[:1000]
	}
	result := input.Result
	if len(result) > 4000 {
		result = result[:4000]
	}

	reqBody, _ := json.Marshal(map[string]string{
		"query":  query,
		"result": result,
	})

	client := &http.Client{Timeout: 30 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, extractURL, strings.NewReader(string(reqBody)))
	if err != nil {
		logger.Warn("memory.extraction.http_error", "error", err)
		return skip("http_build_error")
	}
	req.Header.Set("Content-Type", "application/json")
	if input.ParentWorkflowID != "" {
		req.Header.Set("X-Workflow-ID", input.ParentWorkflowID)
	}

	resp, err := client.Do(req)
	if err != nil {
		logger.Warn("memory.extraction.http_error", "error", err)
		return skip("http_call_error")
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		logger.Warn("memory.extraction.http_status", "status", resp.StatusCode)
		return skip("http_status_error")
	}

	var extraction struct {
		WorthRemembering bool           `json:"worth_remembering"`
		Title            string         `json:"title"`
		Summary          string         `json:"summary"`
		Content          string         `json:"content"`
		SuggestedPath    string         `json:"suggested_path"`
		Tags             []string       `json:"tags"`
		Triples          []memoryTriple `json:"triples"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&extraction); err != nil {
		logger.Warn("memory.extraction.decode_error", "error", err)
		return skip("decode_error")
	}

	if !extraction.WorthRemembering {
		return skip("not_worth_remembering")
	}

	// Quality gate
	// 质量门禁
	if len(extraction.Summary) < 20 || len(extraction.Content) < 100 {
		return skip("low_quality")
	}

	// Cap summary length to keep MEMORY.md index dense
	// 限制 summary 长度，让 MEMORY.md index 保持紧凑
	if len(extraction.Summary) > 400 {
		extraction.Summary = extraction.Summary[:400]
	}

	// Validate and sanitize suggested path
	// 校验并清洗 LLM 给出的 suggested path
	cleanPath, err := validateMemoryPath(extraction.SuggestedPath)
	if err != nil {
		logger.Warn("memory.extraction.invalid_path", "path", extraction.SuggestedPath, "error", err)
		return skip("invalid_path")
	}

	// Resolve base memory directory
	// 解析 memory 根目录
	memDir := getenv("SHANNON_USER_MEMORY_DIR", "/tmp/shannon-users")
	userMemDir := filepath.Join(memDir, input.UserID, "memory")

	// Write the extracted content file
	// 写入抽取出的内容文件
	targetPath := filepath.Join(userMemDir, cleanPath)

	// Final safety: ensure resolved path is inside userMemDir
	// 最后一道保险：确认解析后的 path 仍在 userMemDir 内
	absTarget, _ := filepath.Abs(targetPath)
	absBase, _ := filepath.Abs(userMemDir)
	if !strings.HasPrefix(absTarget, absBase+string(filepath.Separator)) {
		logger.Warn("memory.extraction.path_escape", "target", absTarget, "base", absBase)
		return skip("path_escape")
	}

	if err := os.MkdirAll(filepath.Dir(targetPath), 0755); err != nil {
		logger.Warn("memory.extraction.mkdir_error", "error", err)
		return skip("mkdir_error")
	}

	fileContent := fmt.Sprintf("# %s\n\n%s\n", extraction.Title, extraction.Content)
	if err := os.WriteFile(targetPath, []byte(fileContent), 0644); err != nil {
		logger.Warn("memory.extraction.write_error", "error", err)
		return skip("write_error")
	}

	if err := appendMemoryTriples(userMemDir, cleanPath, extraction.Triples); err != nil {
		logger.Warn("memory.extraction.triple_append_error", "error", err)
	}

	// Update MEMORY.md index
	// 更新 MEMORY.md index
	if err := updateMemoryIndex(userMemDir, cleanPath, extraction.Summary); err != nil {
		logger.Warn("memory.extraction.index_error", "error", err)
		// File was written, just index failed — still count as extracted
		// 文件已写入，只是 index 更新失败 —— 仍算作 extracted
	}

	// [SG2:go6.memory.skip-reasons] 成功路径只打一条 success 日志，返回值只有一个布尔和一个相对路径；所有失败都走 skip()，disabled、no_user_id、short_result、http_status_error、low_quality、path_escape 等十余种原因只写进日志。
	// 调用方拿到的是 Extracted:false 加一个 SkipReason，没有重试也没有指标；索引更新失败甚至不算失败——文件已写入就仍返回 Extracted:true。
	logger.Info("memory.extraction.success",
		"user_id", input.UserID,
		"path", cleanPath,
		"content_len", len(extraction.Content),
	)

	return &MemoryExtractResult{
		Extracted: true,
		FilePath:  cleanPath,
	}, nil
}

// appendMemoryTriples appends validated triples to triples.jsonl as JSONL records.
// appendMemoryTriples 把校验过的 triples 以 JSONL record 追加到 triples.jsonl。
func appendMemoryTriples(memoryDir, sourceFile string, triples []memoryTriple) error {
	// [SG2:go6.memory.triples-deadend] 三元组写入本身很简单：校验 h/r/t 非空、补 src 与 UTC 时间戳、以 JSONL 追加到 triples.jsonl；但全仓没有任何代码读这个文件，它不进提示词、不参与召回、也不去重。
	// 唯一能碰到它的地方是网关的下载端点，所以它只是磁盘上一个不断变大的副产品；把「三元组已经落盘」当成图谱能力已经存在会误判。
	if sourceFile == "" || len(triples) == 0 {
		return nil
	}

	var records []memoryTripleRecord
	for _, triple := range triples {
		h := strings.TrimSpace(triple.H)
		r := strings.TrimSpace(triple.R)
		t := strings.TrimSpace(triple.T)
		if h == "" || r == "" || t == "" {
			continue
		}
		records = append(records, memoryTripleRecord{
			H:   h,
			R:   r,
			T:   t,
			Src: sourceFile,
			Ts:  time.Now().UTC().Format(time.RFC3339),
		})
	}
	if len(records) == 0 {
		return nil
	}

	memoryIndexMu.Lock()
	defer memoryIndexMu.Unlock()

	triplesPath := filepath.Join(memoryDir, "triples.jsonl")
	f, err := os.OpenFile(triplesPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("open triples file: %w", err)
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	for _, record := range records {
		if err := enc.Encode(record); err != nil {
			return fmt.Errorf("encode triple: %w", err)
		}
	}

	return nil
}

// validateMemoryPath validates and sanitizes the suggested path from the LLM.
// validateMemoryPath 校验并清洗 LLM 给出的 suggested path。
func validateMemoryPath(suggestedPath string) (string, error) {
	// [SG2:go6.memory.path-sanitize] 文件名来自模型输出，这个函数把它当不可信输入：拒绝绝对路径、Clean 后仍含 .. 就拒、含分隔符就取 Base 拍平、必须 .md、不许隐藏文件，最后用只允许小写字母数字与 ._- 的正则卡死字符集。
	// 写完前还有第二道前缀检查，确认目标绝对路径在用户记忆目录之下；代价是拍平丢掉目录结构，caching/redis.md 与 db/redis.md 都变成 redis.md，后一次抽取覆盖前一次，索引里只留一条。
	if suggestedPath == "" {
		return "", fmt.Errorf("empty path")
	}

	// Reject absolute paths
	// 拒绝绝对路径
	if filepath.IsAbs(suggestedPath) {
		return "", fmt.Errorf("absolute path not allowed")
	}

	// Clean the path
	// 清洗路径
	cleaned := filepath.Clean(suggestedPath)

	// Reject traversal after clean
	// 清洗后仍拒绝路径穿越
	if strings.Contains(cleaned, "..") {
		return "", fmt.Errorf("path traversal not allowed")
	}

	// Flatten: strip directory prefix if LLM suggests subdirectories (e.g. "caching/redis.md" → "redis.md")
	// 拍平：若 LLM 给出子目录则去掉目录前缀（例如 "caching/redis.md" → "redis.md"）
	if strings.Contains(cleaned, string(filepath.Separator)) {
		cleaned = filepath.Base(cleaned)
	}

	// Must end in .md
	// 必须以 .md 结尾
	if !strings.HasSuffix(cleaned, ".md") {
		return "", fmt.Errorf("must end in .md")
	}

	// Reject empty segment names or hidden files
	// 拒绝空段名与隐藏文件
	if strings.HasPrefix(cleaned, ".") {
		return "", fmt.Errorf("hidden files not allowed")
	}

	// Only safe characters
	// 只允许安全字符
	if !safePathRe.MatchString(cleaned) {
		return "", fmt.Errorf("unsafe characters in path: %s", cleaned)
	}

	return cleaned, nil
}

// maxMemoryIndexEntries is the maximum number of entries kept in the MEMORY.md index.
// When exceeded, the oldest entries (by last-updated timestamp) are evicted from the
// index. Content files remain on disk — only the index reference is removed.
// maxMemoryIndexEntries 是 MEMORY.md index 保留的最大条目数。
// 超出后按 last-updated 时间戳淘汰最旧的条目；内容文件仍留在磁盘上，
// 只删除 index 中的引用。
const maxMemoryIndexEntries = 50

// memoryEntry represents a single parsed section from MEMORY.md.
// memoryEntry 表示从 MEMORY.md 解析出的单个 section。
type memoryEntry struct {
	Path      string // filename from ## heading 注：## 标题中的文件名
	Summary   string // description text 注：描述文本
	UpdatedAt time.Time
}

// parseMemoryIndex parses MEMORY.md into structured entries.
// Each entry has format:
// parseMemoryIndex 把 MEMORY.md 解析成结构化 entries。
// 每个 entry 的格式如下：
//
//	## filename.md
//	<!-- updated:2006-01-02T15:04:05Z -->
//	Summary text here
func parseMemoryIndex(content string) (header string, entries []memoryEntry) {
	// Split on ## headings
	// 按 ## 标题切分
	sections := strings.Split(content, "\n## ")
	if len(sections) == 0 {
		return "# User Memory\n", nil
	}
	header = sections[0]

	for _, sec := range sections[1:] {
		lines := strings.SplitN(sec, "\n", 2)
		if len(lines) == 0 {
			continue
		}
		path := strings.TrimSpace(lines[0])
		if path == "" {
			continue
		}
		body := ""
		if len(lines) > 1 {
			body = lines[1]
		}

		e := memoryEntry{Path: path}

		// Extract timestamp from <!-- updated:... --> comment.
		// Always strip the comment line to prevent duplication on re-render.
		// 从 <!-- updated:... --> 注释中取出时间戳。
		// 无论是否解析成功都要剥掉该行，避免重新渲染时重复。
		if strings.Contains(body, "<!-- updated:") {
			if ts := extractTimestamp(body); !ts.IsZero() {
				e.UpdatedAt = ts
			}
			body = stripTimestampComment(body)
		}

		e.Summary = strings.TrimSpace(body)
		entries = append(entries, e)
	}
	return header, entries
}

// extractTimestamp parses <!-- updated:RFC3339 --> from a block of text.
// extractTimestamp 从一段文本中解析出 <!-- updated:RFC3339 -->。
func extractTimestamp(body string) time.Time {
	const prefix = "<!-- updated:"
	const suffix = " -->"
	idx := strings.Index(body, prefix)
	if idx < 0 {
		return time.Time{}
	}
	start := idx + len(prefix)
	end := strings.Index(body[start:], suffix)
	if end < 0 {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, body[start:start+end])
	if err != nil {
		return time.Time{}
	}
	return t
}

// stripTimestampComment removes the <!-- updated:... --> line from body text.
// stripTimestampComment 从正文中移除 <!-- updated:... --> 行。
func stripTimestampComment(body string) string {
	var lines []string
	for line := range strings.SplitSeq(body, "\n") {
		if strings.Contains(line, "<!-- updated:") {
			continue
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

// renderMemoryIndex renders the header + entries back into MEMORY.md format.
// renderMemoryIndex 把 header 与 entries 重新渲染为 MEMORY.md 格式。
func renderMemoryIndex(header string, entries []memoryEntry) string {
	var b strings.Builder
	b.WriteString(strings.TrimRight(header, "\n"))
	b.WriteString("\n")
	for _, e := range entries {
		b.WriteString("\n## ")
		b.WriteString(e.Path)
		b.WriteString("\n")
		if !e.UpdatedAt.IsZero() {
			b.WriteString("<!-- updated:")
			b.WriteString(e.UpdatedAt.UTC().Format(time.RFC3339))
			b.WriteString(" -->\n")
		}
		b.WriteString(e.Summary)
		b.WriteString("\n")
	}
	return b.String()
}

// updateMemoryIndex atomically updates MEMORY.md with an entry for the given file.
// If a heading for the path already exists, its description is updated (no duplicate).
// When the index exceeds maxMemoryIndexEntries, the oldest entries are evicted.
// updateMemoryIndex 以原子方式把一个文件对应的 entry 写进 MEMORY.md。
// 若该 path 的 heading 已存在则原地更新描述（不产生重复项）。
// 条目数超过 maxMemoryIndexEntries 时淘汰最旧的 entry。
func updateMemoryIndex(memoryDir, canonicalPath, summary string) error {
	memoryIndexMu.Lock()
	defer memoryIndexMu.Unlock()

	// [SG2:go6.memory.index-map] MEMORY.md 是这套记忆的目录页：每个 ## 文件名、一行 updated 注释、一段 summary；agent 通过 /memory/ 路径读它才知道有哪些记忆文件，这个函数读出来、改一条、再整份写回去。
	// 同名条目原地改 summary 与时间戳，不产生重复段；超过 50 条按更新时间升序排后保留最新 50，时间戳相同用文件名做稳定 tiebreak，被淘汰的只是索引项，内容文件仍留在磁盘上再没有入口。
	indexPath := filepath.Join(memoryDir, "MEMORY.md")

	// Read existing or create skeleton
	// 读取已有文件，不存在则创建骨架
	data, err := os.ReadFile(indexPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("read MEMORY.md: %w", err)
		}
		data = []byte("# User Memory\n\n")
	}

	header, entries := parseMemoryIndex(string(data))
	now := time.Now().UTC()

	// Check if entry already exists — update in place
	// 条目已存在则原地更新
	found := false
	for i := range entries {
		if entries[i].Path == canonicalPath {
			entries[i].Summary = summary
			entries[i].UpdatedAt = now
			found = true
			break
		}
	}
	if !found {
		entries = append(entries, memoryEntry{
			Path:      canonicalPath,
			Summary:   summary,
			UpdatedAt: now,
		})
	}

	// Evict oldest entries if over cap.
	// Stable tiebreaker on Path ensures deterministic eviction when timestamps match.
	// 超出上限时淘汰最旧的 entry。
	// 时间戳相同时用 Path 做稳定 tiebreaker，保证淘汰结果确定。
	if len(entries) > maxMemoryIndexEntries {
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].UpdatedAt.Equal(entries[j].UpdatedAt) {
				return entries[i].Path < entries[j].Path
			}
			return entries[i].UpdatedAt.Before(entries[j].UpdatedAt)
		})
		entries = entries[len(entries)-maxMemoryIndexEntries:]
	}

	return os.WriteFile(indexPath, []byte(renderMemoryIndex(header, entries)), 0644)
}
