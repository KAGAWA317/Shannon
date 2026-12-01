package server

import (
	"context"
	"fmt"
	"maps"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	auth "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	common "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/common"
	pb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/session"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/session"
)

// SessionServiceImpl implements the Session gRPC service
// SessionServiceImpl 实现 Session gRPC 服务
/*
[CH09][导读] 这是 Redis session 的 gRPC 门面，六个 RPC 里有两个是假的：ListSessions 永远返回空，CreateSession 的 max_history 参数写进去没人读。
 1. 角色：把 pb 请求翻译成 session.Manager 调用，再把结果转回 pb。真正的存储、TTL、缓存全在 manager 里，这里只做形状转换和错误码映射。
 2. 必看：sessionToProto（includeHistory 开关，以及 ExpiresAt 是算出来的而不是读出来的）、ListSessions（注释直说「目前返回空列表」）、AddMessage（拿 role/content 直接追加，没有归属校验）。
 3. 可跳过：DeleteSession、ClearHistory 的错误分支都是同一个模板（ErrSessionNotFound → STATUS_CODE_ERROR），扫一眼即可。
 4. 上下游：上游是任何走 gRPC 的内部调用方 → 本文件 → 下游 session.Manager（Redis）。注意：浏览器读历史不走这里，走网关的 Postgres 查询。
*/
type SessionServiceImpl struct {
	pb.UnimplementedSessionServiceServer
	manager *session.Manager
	logger  *zap.Logger
}

// NewSessionService creates a new session service
// NewSessionService 创建新的 session 服务
func NewSessionService(manager *session.Manager, logger *zap.Logger) *SessionServiceImpl {
	return &SessionServiceImpl{
		manager: manager,
		logger:  logger,
	}
}

// CreateSession creates a new session
// CreateSession 创建新 session
func (s *SessionServiceImpl) CreateSession(ctx context.Context, req *pb.CreateSessionRequest) (*pb.CreateSessionResponse, error) {
	s.logger.Info("Creating new session",
		zap.String("user_id", req.UserId),
		zap.Int32("max_history", req.MaxHistory),
		zap.Int32("ttl_seconds", req.TtlSeconds),
	)

	// Convert protobuf struct to map
	// 把 protobuf struct 转换为 map
	initialContext := make(map[string]any)
	if req.InitialContext != nil {
		initialContext = req.InitialContext.AsMap()
	}

	// Set max history if provided
	// 若提供了 max history 则设置
	/*
		[CH09][跳过] 这段把请求里的 max_history 塞进 initialContext["max_history"]，然后就没有然后了——manager 的 maxHistory 只从配置文件来。
		 1. 结论：想按会话调整历史上限，这个参数是死的。真正生效的是 config/shannon.yaml 的 session.max_history（1000），代码兜底 500。
		 2. 同段的 tenantID 提取值得看一眼：从 auth context 取，取不到就空串；manager 侧只在 tenant 非空时才做隔离比较，所以没有 auth context 的调用方直接跳过归属检查。
	*/
	if req.MaxHistory > 0 {
		initialContext["max_history"] = req.MaxHistory
	}

	// Get tenant from auth context if available
	// 有 authentication context 时从中获取租户
	var tenantID string
	if uc, err := auth.GetUserContext(ctx); err == nil && uc != nil {
		tenantID = uc.TenantID.String()
	}

	// Create session (tenant-aware)
	// 创建 session（支持租户）
	sess, err := s.manager.CreateSession(ctx, req.UserId, tenantID, initialContext)
	if err != nil {
		s.logger.Error("Failed to create session", zap.Error(err))
		return &pb.CreateSessionResponse{
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	// Calculate expiration time
	// 计算过期时间
	expiresAt := time.Now().Add(720 * time.Hour) // Default 30 days 注：默认 30 天
	if req.TtlSeconds > 0 {
		expiresAt = time.Now().Add(time.Duration(req.TtlSeconds) * time.Second)
	}

	return &pb.CreateSessionResponse{
		SessionId: sess.ID,
		CreatedAt: timestamppb.New(sess.CreatedAt),
		ExpiresAt: timestamppb.New(expiresAt),
		Status:    common.StatusCode_STATUS_CODE_OK,
		Message:   "Session created successfully",
	}, nil
}

// GetSession retrieves session details
// GetSession 获取 session 详情
func (s *SessionServiceImpl) GetSession(ctx context.Context, req *pb.GetSessionRequest) (*pb.GetSessionResponse, error) {
	s.logger.Info("Getting session",
		zap.String("session_id", req.SessionId),
		zap.Bool("include_history", req.IncludeHistory),
	)

	sess, err := s.manager.GetSession(ctx, req.SessionId)
	if err != nil {
		if err == session.ErrSessionNotFound {
			return &pb.GetSessionResponse{
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: "Session not found",
			}, nil
		}
		s.logger.Error("Failed to get session", zap.Error(err))
		return &pb.GetSessionResponse{
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	// Convert session to protobuf
	// 把 session 转换为 protobuf
	pbSession := s.sessionToProto(sess, req.IncludeHistory)

	return &pb.GetSessionResponse{
		Session: pbSession,
		Status:  common.StatusCode_STATUS_CODE_OK,
		Message: "Session retrieved successfully",
	}, nil
}

// UpdateSession updates session context
// UpdateSession 更新 session context
func (s *SessionServiceImpl) UpdateSession(ctx context.Context, req *pb.UpdateSessionRequest) (*pb.UpdateSessionResponse, error) {
	s.logger.Info("Updating session",
		zap.String("session_id", req.SessionId),
		zap.Int32("extend_ttl_seconds", req.ExtendTtlSeconds),
	)

	// Get existing session
	// 获取已有 session
	sess, err := s.manager.GetSession(ctx, req.SessionId)
	if err != nil {
		if err == session.ErrSessionNotFound {
			return &pb.UpdateSessionResponse{
				Success: false,
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: "Session not found",
			}, nil
		}
		return &pb.UpdateSessionResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	// Update context if provided
	// 若提供了 context 则更新
	if req.ContextUpdates != nil {
		updates := req.ContextUpdates.AsMap()
		if sess.Context == nil {
			sess.Context = make(map[string]any)
		}
		maps.Copy(sess.Context, updates)
	}

	// Extend TTL if requested
	// 若请求则延长 TTL
	var newExpires time.Time
	if req.ExtendTtlSeconds > 0 {
		ttlDuration := time.Duration(req.ExtendTtlSeconds) * time.Second
		err = s.manager.ExtendSession(ctx, req.SessionId, ttlDuration)
		if err != nil {
			s.logger.Error("Failed to extend session TTL", zap.Error(err))
			return &pb.UpdateSessionResponse{
				Success: false,
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: fmt.Sprintf("Failed to extend TTL: %v", err),
			}, nil
		}
		newExpires = time.Now().Add(ttlDuration)
		sess.ExpiresAt = newExpires
	}

	// Update session
	// 更新 session
	err = s.manager.UpdateSession(ctx, sess)
	if err != nil {
		s.logger.Error("Failed to update session", zap.Error(err))
		return &pb.UpdateSessionResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	return &pb.UpdateSessionResponse{
		Success:      true,
		NewExpiresAt: timestamppb.New(newExpires),
		Status:       common.StatusCode_STATUS_CODE_OK,
		Message:      "Session updated successfully",
	}, nil
}

// DeleteSession deletes a session
// DeleteSession 删除 session
func (s *SessionServiceImpl) DeleteSession(ctx context.Context, req *pb.DeleteSessionRequest) (*pb.DeleteSessionResponse, error) {
	s.logger.Info("Deleting session", zap.String("session_id", req.SessionId))

	err := s.manager.DeleteSession(ctx, req.SessionId)
	if err != nil {
		if err == session.ErrSessionNotFound {
			return &pb.DeleteSessionResponse{
				Success: false,
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: "Session not found",
			}, nil
		}
		s.logger.Error("Failed to delete session", zap.Error(err))
		return &pb.DeleteSessionResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	return &pb.DeleteSessionResponse{
		Success: true,
		Status:  common.StatusCode_STATUS_CODE_OK,
		Message: "Session deleted successfully",
	}, nil
}

// ListSessions lists user sessions
// ListSessions 列出用户的 session
/*
[CH09][!坑点] ListSessions 是个空实现：注释写着生产环境应该查 Redis，然后直接 return 空数组加 OK 状态。
 1. 触发条件：任何客户端调 ListSessions 都会得到 sessions=[]、total_count=0、status=OK。它不报错，所以调用方无法区分「这个用户没有会话」和「这个接口没实现」。
 2. 对照：真正能列出会话的是网关的 HTTP 接口 handlers/session.go::ListSessions，它查 Postgres 的 sessions 表并 LEFT JOIN task_executions。同一个语义，两个实现，一个真的一个假的。
 3. 规避：要么删掉这个 RPC（proto 里保留字段号），要么让它返回 Unimplemented；返回空列表加 OK 是最坏的一种——测试会过，线上会空。
*/
func (s *SessionServiceImpl) ListSessions(ctx context.Context, req *pb.ListSessionsRequest) (*pb.ListSessionsResponse, error) {
	s.logger.Info("Listing sessions",
		zap.String("user_id", req.UserId),
		zap.Bool("active_only", req.ActiveOnly),
		zap.Int32("limit", req.Limit),
	)

	// In production, would query Redis for user sessions
	// For now, return empty list
	// 生产环境中应从 Redis 查询用户的 session
	// 目前返回空列表
	return &pb.ListSessionsResponse{
		Sessions:   []*pb.SessionSummary{},
		TotalCount: 0,
		Status:     common.StatusCode_STATUS_CODE_OK,
		Message:    "Sessions retrieved successfully",
	}, nil
}

// AddMessage adds a message to session history
// AddMessage 把消息加入 session 历史
func (s *SessionServiceImpl) AddMessage(ctx context.Context, req *pb.AddMessageRequest) (*pb.AddMessageResponse, error) {
	s.logger.Info("Adding message to session",
		zap.String("session_id", req.SessionId),
		zap.String("role", req.Message.Role),
	)

	// Convert protobuf message to internal format
	// 把 protobuf 消息转换为内部格式
	msg := session.Message{
		ID:        req.Message.Id,
		Role:      req.Message.Role,
		Content:   req.Message.Content,
		Timestamp: req.Message.Timestamp.AsTime(),
	}

	err := s.manager.AddMessage(ctx, req.SessionId, msg)
	if err != nil {
		if err == session.ErrSessionNotFound {
			return &pb.AddMessageResponse{
				Success: false,
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: "Session not found",
			}, nil
		}
		s.logger.Error("Failed to add message", zap.Error(err))
		return &pb.AddMessageResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	// Get updated history size
	// 获取更新后的历史长度
	sess, _ := s.manager.GetSession(ctx, req.SessionId)
	historySize := 0
	if sess != nil {
		historySize = len(sess.History)
	}

	return &pb.AddMessageResponse{
		Success:     true,
		HistorySize: int32(historySize),
		Status:      common.StatusCode_STATUS_CODE_OK,
		Message:     "Message added successfully",
	}, nil
}

// ClearHistory clears session message history
// ClearHistory 清空 session 的消息历史
func (s *SessionServiceImpl) ClearHistory(ctx context.Context, req *pb.ClearHistoryRequest) (*pb.ClearHistoryResponse, error) {
	s.logger.Info("Clearing session history",
		zap.String("session_id", req.SessionId),
		zap.Bool("keep_context", req.KeepContext),
	)

	// Get session
	// 获取 session
	sess, err := s.manager.GetSession(ctx, req.SessionId)
	if err != nil {
		if err == session.ErrSessionNotFound {
			return &pb.ClearHistoryResponse{
				Success: false,
				Status:  common.StatusCode_STATUS_CODE_ERROR,
				Message: "Session not found",
			}, nil
		}
		return &pb.ClearHistoryResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	// Clear history
	// 清空历史
	sess.History = []session.Message{}

	// Clear context if requested
	// 若请求则清空 context
	if !req.KeepContext {
		sess.Context = make(map[string]any)
	}

	// Update session
	// 更新 session
	err = s.manager.UpdateSession(ctx, sess)
	if err != nil {
		s.logger.Error("Failed to clear history", zap.Error(err))
		return &pb.ClearHistoryResponse{
			Success: false,
			Status:  common.StatusCode_STATUS_CODE_ERROR,
			Message: err.Error(),
		}, nil
	}

	return &pb.ClearHistoryResponse{
		Success: true,
		Status:  common.StatusCode_STATUS_CODE_OK,
		Message: "History cleared successfully",
	}, nil
}

// Helper function to convert internal session to protobuf
// 把内部 session 转换为 protobuf 的辅助函数
/*
[CH09][→下一站] includeHistory 是这里唯一有分量的开关：false 时 history 字段整个不填，true 时逐条拷贝 id/role/content/timestamp——注意 token 与 cost 不拷。
 1. 也就是说，即使你把整段历史取回去，也拿不到每条消息花了多少 token；用量只能在 Metrics 里看总数（TotalMessages / TotalTokens / TotalCostUsd）。
 2. 下一站：go/orchestrator/cmd/gateway/internal/handlers/session.go —— 浏览器实际读历史的地方。它不碰这个 gRPC 服务，直接查 Postgres。
*/
func (s *SessionServiceImpl) sessionToProto(sess *session.Session, includeHistory bool) *pb.Session {
	/*
		[CH09][★核心] 返回给调用方的过期时间是算出来的：CreatedAt 加 720 小时，不是 session 里真实的 ExpiresAt。
		 1. 机制：一个常量写死在转换函数里，注释写着 Default 30 days。无论 session 被 ExtendSession 续过多久、无论 CreateSession 时传的 ttl_seconds 是多少，proto 里的 ExpiresAt 永远是创建时间 + 30 天。
		 2. 后果：客户端拿这个字段做「还有几天过期」的提示会一直算错；更隐蔽的是 CreateSession 那条路径返回的是按 req.TtlSeconds 算的 expiresAt（正确），GetSession 返回的是常量（错误）——同一个会话，两个接口两个答案。
		 3. 为什么容易写错：Session 结构体里明明有 ExpiresAt 字段，转换时却重新算了一遍。这类 bug 编译器不管，单测不写就永远发现不了。
		 4. 正确做法：直接 timestamppb.New(sess.ExpiresAt)，一行，且与 Redis 里的 TTL 天然一致。
	*/
	pbSession := &pb.Session{
		Id:         sess.ID,
		UserId:     sess.UserID,
		CreatedAt:  timestamppb.New(sess.CreatedAt),
		LastActive: timestamppb.New(sess.UpdatedAt),
		ExpiresAt:  timestamppb.New(sess.CreatedAt.Add(720 * time.Hour)), // Default 30 days 注：默认 30 天
	}

	// Convert context to protobuf struct
	// 把 context 转换为 protobuf struct
	if sess.Context != nil {
		pbContext, _ := structpb.NewStruct(sess.Context)
		pbSession.Context = pbContext
	}

	// Include history if requested
	// 若请求则包含历史
	if includeHistory {
		pbSession.History = make([]*pb.Message, len(sess.History))
		for i, msg := range sess.History {
			pbSession.History[i] = &pb.Message{
				Id:        msg.ID,
				Role:      msg.Role,
				Content:   msg.Content,
				Timestamp: timestamppb.New(msg.Timestamp),
			}
		}
	}

	// Add metrics (from session totals)
	// 添加指标（取自 session 累计值）
	pbSession.Metrics = &pb.SessionMetrics{
		TotalMessages: int32(len(sess.History)),
		TotalTokens:   int32(sess.TotalTokensUsed),
		TotalCostUsd:  sess.TotalCostUSD,
	}

	return pbSession
}

// RegisterSessionServiceServer registers the service with the gRPC server
// RegisterSessionServiceServer 把服务注册到 gRPC server
func RegisterSessionServiceServer(s *grpc.Server, srv pb.SessionServiceServer) {
	pb.RegisterSessionServiceServer(s, srv)
}
