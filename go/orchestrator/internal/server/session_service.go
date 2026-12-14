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
	// [SG2:go6.sess.max-history-dead] 请求里的 max_history 只是被塞进 initialContext 就再没人读：manager 的上限只从配置来（yaml 1000、代码默认 500），想按会话调历史深度这个参数是死的。
	// 同段 tenantID 值得看一眼：从 auth context 取，取不到留空串，manager 只在 tenant 非空时才做归属比较——没有 auth context 的调用方因此直接跳过隔离检查。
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

	// [SG2:go6.sess.list-stub] ListSessions 是空实现：只打一条 Info 日志就返回空数组、total_count=0 与 OK 状态，调用方分不出「没有会话」和「这个 RPC 没实现」。
	// 真正能列会话的是网关 HTTP 的 handlers/session.go::ListSessions，查 Postgres 的 sessions 表；同一个语义两个实现，一个真的一个假的，测试会过、线上会空。
	// 要修就删掉这个 RPC 或改成 Unimplemented；返回空列表加 OK 是最坏的一种，它把「未实现」伪装成了「查询成功且为空」。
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
func (s *SessionServiceImpl) sessionToProto(sess *session.Session, includeHistory bool) *pb.Session {
	pbSession := &pb.Session{
		Id:         sess.ID,
		UserId:     sess.UserID,
		CreatedAt:  timestamppb.New(sess.CreatedAt),
		LastActive: timestamppb.New(sess.UpdatedAt),
		ExpiresAt:  timestamppb.New(sess.CreatedAt.Add(720 * time.Hour)), // Default 30 days 注：默认 30 天
	}

	// Convert context to protobuf struct
	// 把 context 转换为 protobuf struct
	// [SG2:go6.sess.history-projection] includeHistory 是这里唯一有分量的开关：false 时 history 整个不填，true 时逐条拷 id/role/content/timestamp 四个字段，token 与 cost 不拷。
	// 所以把整段历史取回去也拿不到每条消息花了多少 token，用量只能去 Metrics 看总数（TotalMessages/TotalTokens/TotalCostUsd）；想按消息记账得另开接口。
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
	// [SG2:go6.sess.expires-constant] 返回给调用方的过期时间是算出来的：CreatedAt 加 720 小时写死在转换函数里，不是 session 里真实的 ExpiresAt。
	// 于是 ExtendSession 续过多久都没用，CreateSession 传的 ttl_seconds 也留不下来，proto 里的 ExpiresAt 永远是创建时间加 30 天——而 Session 结构体明明有 ExpiresAt 字段。
	// 更隐蔽的是同一会话两个答案：CreateSession 按 req.TtlSeconds 算、缺省也是 720 小时，GetSession 走常量，客户端做「还有几天过期」的提示会一直算错。
	pb.RegisterSessionServiceServer(s, srv)
}
