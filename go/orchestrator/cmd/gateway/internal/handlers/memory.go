package handlers

import (
	"encoding/base64"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"go.uber.org/zap"
)

// MemoryHandler handles user memory file operations.
//MemoryHandler 处理用户 memory 文件操作。
type MemoryHandler struct {
	logger      *zap.Logger
	memoryBaseDir string
}

// NewMemoryHandler creates a new memory handler.
//NewMemoryHandler 创建一个 memory handler。
func NewMemoryHandler(logger *zap.Logger) *MemoryHandler {
	memoryBaseDir := os.Getenv("SHANNON_USER_MEMORY_DIR")
	if memoryBaseDir == "" {
		memoryBaseDir = "/tmp/shannon-users"
	}

	return &MemoryHandler{
		logger:      logger,
		memoryBaseDir: memoryBaseDir,
	}
}

// ListMemoryFiles handles GET /api/v1/memory/files
// Lists files in the authenticated user's memory directory.
// user_id is derived from the auth token — never from URL input.
// ListMemoryFiles 处理 GET /api/v1/memory/files：列出 authenticated 用户 memory 目录下的文件；
// user_id 只来自 auth token，绝不取自 URL 输入。
/*
[CH08][导读] 231 行两个端点，是磁盘记忆唯一对外的窗口；它读的是 /tmp/shannon-users/<uid>/memory/，和 Qdrant 没有任何关系。
 1. 角色：ListMemoryFiles 列目录（GET /api/v1/memory/files），DownloadMemoryFile 取单个文件（GET /api/v1/memory/files/{path...}），路由挂在 cmd/gateway/main.go:615 与 :629。
 2. 必看：user_id 只来自 auth.UserContext（memory.go:42-48）、目录不存在返回空列表而不是 404（:84-89）、下载路径的三重校验（:135、:162-177）。
 3. 可跳过：FileInfo/ListFilesResponse/DownloadResponse 三个结构体，它们复用 workspace.go 的定义，字段与前端契约一致。
 4. 上下游：上游浏览器 → 网关鉴权中间件 → 本文件 → 下游 os.ReadDir / os.ReadFile 读挂载卷 shannon-users。
*/
func (h *MemoryHandler) ListMemoryFiles(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	/*
		[CH08][★核心] 用户隔离靠一行：user_id 只从 token 解出来的 UserContext 拿，URL 里没有任何用户标识可传——这是这套 API 唯一正确的设计决定。
		 1. 机制：之后所有路径都是 filepath.Join(memoryBaseDir, userID, "memory")，再 Abs 后用前缀比较确认没逃出基目录（memory.go:67-80）；user_id 本身再过一次 validateMemoryUserID（:52）。
		 2. 纵深防御的层次：UUID 格式本身不含 / 和 ..，但代码仍按「格式可能变」来校验（:226-230 直接复用 workspace 的 session 校验）；基目录比较则防的是拼接逻辑出错。
		 3. 与抽取端的对称性：写入端用 validUserID（memory_extract.go:62）限制为字母数字加 -_，读取端用同一套字符集；两端不一致就会出现「写得进去但读不出来」的目录。
		 4. 状态落点：只读，不产生任何状态；连访问日志都只是 logger.Info（:60-63、:149-152）。
	*/
	userID := userCtx.UserID.String()

	// Validate user_id for filesystem safety (UUID format is always safe, but defense in depth)
	// 校验 user_id 以保证文件系统安全（UUID 格式本身安全，这里是纵深防御）。
	if err := validateMemoryUserID(userID); err != nil {
		h.logger.Error("Invalid user_id from auth context", zap.String("user_id", userID), zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}

	memoryDir := filepath.Join(h.memoryBaseDir, userID, "memory")

	h.logger.Info("Listing user memory files",
		zap.String("user_id", userID),
		zap.String("memory_dir", memoryDir),
	)

	// Resolve and verify path stays within base
	// 解析路径并确认没有逃出基目录。
	absTarget, err := filepath.Abs(memoryDir)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}
	absBase, err := filepath.Abs(h.memoryBaseDir)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}
	if !strings.HasPrefix(absTarget, absBase+string(filepath.Separator)) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "path escapes base directory"})
		return
	}

	// If memory directory doesn't exist, return empty list
	//memory 目录不存在时返回空列表
	entries, err := os.ReadDir(absTarget)
	if err != nil {
		if os.IsNotExist(err) {
			writeJSON(w, http.StatusOK, ListFilesResponse{Success: true, Files: []FileInfo{}})
			return
		}
		h.logger.Error("Failed to read memory directory", zap.Error(err))
		errMsg := "failed to read directory"
		writeJSON(w, http.StatusInternalServerError, ListFilesResponse{Success: false, Error: &errMsg})
		return
	}

	files := make([]FileInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.Name() == "lost+found" {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		files = append(files, FileInfo{
			Name:      entry.Name(),
			Path:      entry.Name(),
			IsDir:     entry.IsDir(),
			SizeBytes: uint64(info.Size()),
		})
	}

	writeJSON(w, http.StatusOK, ListFilesResponse{Success: true, Files: files})
}

// DownloadMemoryFile handles GET /api/v1/memory/files/{path...}
// Downloads a file from the authenticated user's memory directory.
// DownloadMemoryFile 处理 GET /api/v1/memory/files/{path...}：从 authenticated 用户的 memory 目录下载文件。
func (h *MemoryHandler) DownloadMemoryFile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userCtx, ok := ctx.Value(auth.UserContextKey).(*auth.UserContext)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	filePath := r.PathValue("path")
	if filePath == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "file path is required"})
		return
	}

	// Security: reject path traversal
	//安全：拒绝路径穿越
	if strings.Contains(filePath, "..") || strings.HasPrefix(filePath, "/") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid path"})
		return
	}

	userID := userCtx.UserID.String()
	if err := validateMemoryUserID(userID); err != nil {
		h.logger.Error("Invalid user_id from auth context", zap.String("user_id", userID), zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}

	/*
		[CH08][→下一站] 下载端点的目录拼接在第二次出现的位置（memory.go:147），与列表端点完全一致；两个端点共用一套路径规则。
		 1. 磁盘这条线到此闭环：写入只有 ExtractMemoryActivity 一条（外加沙箱内 agent 自己写），读出是沙箱挂载加这两个 HTTP 端点，中间没有数据库。
		 2. 下一站：go/orchestrator/internal/activities/supervisor_memory.go —— 第三套东西：看起来像「记忆」，其实是每次调用现算的策略视图，背后是 Qdrant 加 agent_executions 聚合。
	*/
	memoryDir := filepath.Join(h.memoryBaseDir, userID, "memory")

	h.logger.Info("Downloading memory file",
		zap.String("user_id", userID),
		zap.String("file_path", filePath),
	)

	// Reuse the workspace download pattern (text vs binary, path escape checks)
	// 复用 workspace 的下载逻辑（区分文本/二进制、路径逃逸检查）。
	/*
		[CH08][!坑点] 下载端点不限制扩展名、不限制大小：MEMORY.md、triples.jsonl、以及 agent 自己写进 /memory 的任何文件都能整份读进内存再回包。
		 1. 触发条件：目录里出现大文件即可——沙箱内 agent 可以往 /memory 写（rust/agent-core/src/sandbox_service.rs:399，单用户配额 10MB），抽取路径写 markdown 没有配额。
		 2. 后果一：os.ReadFile 全量读入（memory.go:198），10MB 文件会变成进程内 10MB 加 base64 后的 13MB 字符串（:213），同时打给客户端；并发几个请求就是内存峰值。
		 3. 后果二：二进制走 base64、文本走原文（:210-214），响应是 JSON 而非流式，前端拿到的是「文件内容字符串」而不是文件——大文件既慢又占内存。
		 4. 业界对照：对象存储的下载接口一定是流式加 Range 加大小上限；这里是把文件系统当 KV 读。规避：加扩展名白名单（.md/.jsonl）、加大小上限、改成 io.Copy 流式返回。
	*/
	h.downloadFileFromDir(w, memoryDir, filePath)
}

// downloadFileFromDir reads a file from a directory with security checks.
// downloadFileFromDir 在带安全检查的前提下从目录读取文件。
func (h *MemoryHandler) downloadFileFromDir(w http.ResponseWriter, baseDir, filePath string) {
	fullPath := filepath.Join(baseDir, filePath)

	absPath, err := filepath.Abs(fullPath)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid path"})
		return
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		return
	}
	if !strings.HasPrefix(absPath, absBase+string(filepath.Separator)) && absPath != absBase {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "path escapes directory"})
		return
	}

	info, err := os.Stat(absPath)
	if err != nil {
		if os.IsNotExist(err) {
			errMsg := "file not found"
			writeJSON(w, http.StatusNotFound, DownloadResponse{Success: false, Error: &errMsg})
			return
		}
		h.logger.Error("Failed to stat file", zap.Error(err))
		errMsg := "failed to read file"
		writeJSON(w, http.StatusInternalServerError, DownloadResponse{Success: false, Error: &errMsg})
		return
	}

	if info.IsDir() {
		errMsg := "path is a directory"
		writeJSON(w, http.StatusBadRequest, DownloadResponse{Success: false, Error: &errMsg})
		return
	}

	data, err := os.ReadFile(absPath)
	if err != nil {
		h.logger.Error("Failed to read file", zap.Error(err))
		errMsg := "failed to read file"
		writeJSON(w, http.StatusInternalServerError, DownloadResponse{Success: false, Error: &errMsg})
		return
	}

	ct := detectContentType(filePath)
	size := uint64(len(data))

	var content string
	if isTextContentType(ct) {
		content = string(data)
	} else {
		content = base64.StdEncoding.EncodeToString(data)
	}

	writeJSON(w, http.StatusOK, DownloadResponse{
		Success:     true,
		Content:     &content,
		ContentType: &ct,
		SizeBytes:   &size,
	})
}

// validateMemoryUserID validates a user_id for filesystem path safety.
// validateMemoryUserID 校验 user_id 可安全用于文件系统路径。
/*
[CH08][跳过] 这个函数只有一行转发：validateWorkspaceSessionID(userID)，字符集与 workspace 的 session_id 共用一套。
 1. 记住结论即可：它挡的是路径字符，不挡越权；越权防护在前面那一步（user_id 来自 token）。
 2. 想改规则只有一处：workspace.go 里的 validateWorkspaceSessionID，改它会同时影响 workspace 与 memory 两个模块。
*/
func validateMemoryUserID(userID string) error {
	// UUIDs from auth context are always safe (hex + hyphens),
	// but validate defensively in case format changes.
	// auth context 里的 UUID 本身安全（十六进制 + 连字符），仍做防御性校验以防格式变化。
	return validateWorkspaceSessionID(userID)
}
