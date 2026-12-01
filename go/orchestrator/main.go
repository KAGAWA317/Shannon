package main

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
	authpkg "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/auth"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/circuitbreaker"
	cfg "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/config"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/daemon"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/db"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/embeddings"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/health"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/httpapi"
	_ "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/metrics" // Import for side effects 注：仅为副作用导入
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pricing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/registry"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/schedules"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/server"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/session"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/streaming"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/temporal"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/tracing"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/vectordb"
	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/workflows"

	"context"

	agentpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/agent"
	orchpb "github.com/Kocoro-lab/Shannon/go/orchestrator/internal/pb/orchestrator"
	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	redisv9 "github.com/redis/go-redis/v9"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
)

/*
[CH13][导读] 进程装配：连 Temporal、起 gRPC 与 HTTP、建一次注册表、按队列起 worker。本章只关心最后一件事，因为它决定了预算账本有几份。
 1. 角色：把所有组件接起来并阻塞等退出信号；路由逻辑一行都不在这里。
 2. 必看：起 worker 的那个闭包、优先级队列与单队列两条分支、注册表只建一次但注册对每个 worker 各调一次。
 3. 可跳过：配置加载、数据库迁移、健康检查、优雅退出的信号处理。
 4. 上下游：上游是容器启动；下游是注册表与本进程的 worker。
*/
func main() {
	// Create a root context for background services
	// 为后台服务创建根 context
	ctx := context.Background()
	// Initialize logger
	// 初始化 logger
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	defer logger.Sync()

	// Load feature defaults (non-fatal if missing) and resolve workflow runtime knobs
	// 加载 feature 默认值（缺失不致命），并解析 workflow 运行时开关。
	workflowRuntime := cfg.ResolveWorkflowRuntime(nil)
	if featuresCfg, err := cfg.Load(); err != nil {
		logger.Warn("Failed to load feature configuration", zap.Error(err))
	} else {
		workflowRuntime = cfg.ResolveWorkflowRuntime(featuresCfg)
	}
	if workflowRuntime.BypassFromEnv {
		logger.Warn("Environment variable overrides workflow synthesis bypass",
			zap.String("env", "WORKFLOW_SYNTH_BYPASS_SINGLE"),
			zap.String("config_key", "workflows.synthesis.bypass_single_result"))
	}
	if workflowRuntime.ToolParallelismFromEnv {
		logger.Warn("Environment variable overrides tool parallelism",
			zap.String("env", "TOOL_PARALLELISM"),
			zap.String("config_key", "workflows.tool_execution.parallelism"))
	} else if os.Getenv("TOOL_PARALLELISM") == "" && workflowRuntime.ToolParallelism > 0 {
		_ = os.Setenv("TOOL_PARALLELISM", strconv.Itoa(workflowRuntime.ToolParallelism))
	}
	if workflowRuntime.AutoSelectionFromEnv {
		logger.Warn("Environment variable overrides automatic tool selection",
			zap.String("env", "ENABLE_TOOL_SELECTION"),
			zap.String("config_key", "workflows.tool_execution.auto_selection"))
	} else {
		defaultSelection := "0"
		if workflowRuntime.AutoToolSelection {
			defaultSelection = "1"
		}
		if os.Getenv("ENABLE_TOOL_SELECTION") == "" {
			_ = os.Setenv("ENABLE_TOOL_SELECTION", defaultSelection)
		}
	}

	templateDirs := []string{"config/workflows"}
	if envDirs := os.Getenv("TEMPLATES_PATH"); envDirs != "" {
		templateDirs = splitSearchPaths(envDirs)
	} else {
		containerTemplates := "/app/config/workflows"
		if info, err := os.Stat(containerTemplates); err == nil && info.IsDir() {
			templateDirs = append(templateDirs, containerTemplates)
		}
	}
	if reg, err := workflows.InitTemplateRegistry(logger, templateDirs...); err != nil {
		logger.Warn("Template registry initialized with warnings", zap.Strings("paths", templateDirs), zap.Error(err))
	} else {
		templateCount := len(reg.List())
		if templateCount == 0 {
			logger.Warn("Template registry contains no templates", zap.Strings("paths", templateDirs))
		} else {
			logger.Info("Template registry ready", zap.Int("templates", templateCount), zap.Strings("paths", templateDirs))
		}
	}

	// Start circuit breaker metrics collection
	// 启动 circuit breaker 指标采集
	circuitbreaker.StartMetricsCollection()

	// ------------------------------------------------------------------
	// Bring up Health manager and HTTP endpoints early so they respond
	// even if later components (Temporal worker, etc.) are still starting.
	// ------------------------------------------------------------------
	// 尽早启动 Health manager 与 HTTP 端点，这样即使后续组件（Temporal worker 等）仍在启动，它们也能 response。
	hm := health.NewManager(logger)
	healthPort := getEnvOrDefaultInt("HEALTH_PORT", 8081)
	// Shared HTTP mux for admin endpoints (health, approvals, metrics if desired)
	// admin 端点共用的 HTTP mux（health、approvals，必要时还有 metrics）。
	httpMux := http.NewServeMux()
	// Register health endpoints on shared mux
	// 在共享 mux 上注册 health 端点
	healthHandler := health.NewHTTPHandler(hm, logger)
	healthHandler.RegisterRoutes(httpMux)
	// Configure streaming ring capacity via env (polish)
	// 通过环境变量配置 streaming ring 容量（打磨项）
	if capStr := os.Getenv("STREAMING_RING_CAPACITY"); capStr != "" {
		if n, err := strconv.Atoi(capStr); err == nil && n > 0 {
			streaming.Configure(n)
		}
	}
	// Register streaming SSE/WS on the shared admin HTTP mux (community-ready)
	// 在共享 admin HTTP mux 上注册 streaming 的 SSE/WS（community-ready）
	streamingHandler := httpapi.NewStreamingHandler(streaming.Get(), logger)
	streamingHandler.RegisterRoutes(httpMux)

	// Start background checks and shared HTTP server
	// 启动后台检查与共享 HTTP server
	go func() {
		_ = hm.Start(ctx)
		server := &http.Server{
			Addr:         ":" + strconv.Itoa(healthPort),
			Handler:      httpMux,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 0, // Disable for SSE streaming (set per-handler if needed) 注：SSE streaming 需禁用写超时（必要时可在单个 handler 上设置）
			IdleTimeout:  120 * time.Second,
		}
		logger.Info("Admin HTTP server listening", zap.Int("port", healthPort))
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("Admin HTTP server failed", zap.Error(err))
		}
	}()

	// Initialize database client
	// 初始化数据库客户端
	dbConfig := &db.Config{
		Host:     getEnvOrDefault("POSTGRES_HOST", "postgres"),
		Port:     getEnvOrDefaultInt("POSTGRES_PORT", 5432),
		User:     getEnvOrDefault("POSTGRES_USER", "shannon"),
		Password: getEnvOrDefault("POSTGRES_PASSWORD", "shannon"),
		Database: getEnvOrDefault("POSTGRES_DB", "shannon"),
		SSLMode:  getEnvOrDefault("POSTGRES_SSLMODE", "disable"),
	}

	dbClient, err := db.NewClient(dbConfig, logger)
	if err != nil {
		logger.Fatal("Failed to initialize database client", zap.Error(err))
	}
	defer dbClient.Close()

	// Set global dbClient for activities to use
	// 设置全局 dbClient 供 activities 使用
	activities.SetGlobalDBClient(dbClient)

	// Register database health checker immediately
	// 立即注册数据库健康检查器
	if dbClient != nil {
		dbChecker := health.NewDatabaseHealthChecker(dbClient.GetDB(), dbClient.Wrapper(), logger)
		_ = hm.RegisterChecker(dbChecker)
		// Initialize persistent event store for streaming logs
		// 初始化用于 streaming 日志的持久化 event 存储。
		streaming.InitializeEventStore(dbClient, logger)
	}

	// Start configuration manager (hot-reload) - ASYNC to prevent deadlock
	// 启动配置管理器（热加载）——异步启动，避免死锁。
	var shannonCfgMgr *cfg.ShannonConfigManager
	cfgReady := make(chan struct{})
	go func() {
		configDir := "/app/config" // default inside container; can be overridden later 注：容器内默认路径，之后可覆盖
		configMgr, err := cfg.NewConfigManager(configDir, logger)
		if err != nil {
			logger.Warn("Config manager init failed", zap.Error(err))
			return
		}

		// Use context with timeout to prevent deadlock
		// 使用带 timeout 的 context，防止死锁。
		configCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		if err := configMgr.Start(configCtx); err != nil {
			logger.Warn("Config manager start failed", zap.Error(err))
			return
		}

		shannonCfgMgr = cfg.NewShannonConfigManager(configMgr, logger)
		if err := shannonCfgMgr.Initialize(); err != nil {
			logger.Warn("Shannon config init failed", zap.Error(err))
		} else {
			logger.Info("Shannon configuration loaded successfully")
			// Signal that config is available for dependent components
			// 通知配置已可用，供依赖它的组件使用
			close(cfgReady)

			// Register pricing validator and hot-reload handler for models.yaml
			// 为 models.yaml 注册 pricing 校验器与热加载 handler
			configMgr.RegisterValidator("models.yaml", func(m map[string]any) error { return pricing.ValidateMap(m) })
			configMgr.RegisterHandler("models.yaml", func(ev cfg.ChangeEvent) error {
				pricing.Reload()
				logger.Info("Pricing configuration reloaded", zap.String("file", ev.File), zap.String("action", ev.Action))
				return nil
			})

			// Initialize policy engine from Shannon configuration
			// 从 Shannon 配置初始化 policy engine
			if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
				if err := activities.InitializePolicyEngineFromShannonConfig(&shCfg.Policy); err != nil {
					logger.Warn("Failed to initialize policy engine from Shannon config", zap.Error(err))
				} else {
					// Register policy reload handler for .rego file changes
					// 为 .rego 文件变更注册 policy 热加载 handler
					if engine := activities.GetPolicyEngine(); engine != nil {
						configMgr.RegisterPolicyHandler(func() error {
							logger.Info("Reloading policy engine due to .rego file change")
							return engine.LoadPolicies()
						})
						logger.Info("Policy reload handler registered for .rego files")
					}
				}

				// Initialize embedding service and vectordb from Shannon config
				// 从 Shannon 配置初始化 embedding 服务与 vectordb
				{
					// Embeddings - prefer new Embeddings config, fall back to Vector config
					// Embeddings：优先使用新的 Embeddings 配置，缺失时回退到旧的 Vector 配置。
					var ecfg embeddings.Config

					// Check if new Embeddings section exists
					// 检查是否存在新的 Embeddings 配置段
					if shCfg.Embeddings.BaseURL != "" {
						// Use new embeddings configuration
						// 使用新的 embeddings 配置
						ecfg = embeddings.Config{
							BaseURL:      shCfg.Embeddings.BaseURL,
							DefaultModel: shCfg.Embeddings.DefaultModel,
							Timeout:      shCfg.Embeddings.Timeout,
							CacheTTL:     shCfg.Embeddings.CacheTTL,
							MaxLRU:       shCfg.Embeddings.MaxLRU,
							EnableRedis:  shCfg.Vector.UseRedisCache, // Still use Vector config for Redis 注：Redis 仍沿用 Vector 配置
							RedisAddr:    shCfg.Vector.RedisAddr,
							Chunking: embeddings.ChunkingConfig{
								Enabled:       shCfg.Embeddings.Chunking.Enabled,
								MaxTokens:     shCfg.Embeddings.Chunking.MaxTokens,
								OverlapTokens: shCfg.Embeddings.Chunking.OverlapTokens,
								TokenizerMode: "simple", // Default to simple tokenizer 注：默认使用 simple tokenizer
							},
						}
						logger.Info("Using new embeddings configuration with chunking",
							zap.Bool("chunking_enabled", ecfg.Chunking.Enabled),
							zap.Int("max_tokens", ecfg.Chunking.MaxTokens))
					} else {
						// Fall back to legacy configuration from Vector section
						// 回退到 Vector 配置段中的旧版配置
						base := shCfg.Agents.LLMServiceEndpoint
						if base == "" {
							base = getEnvOrDefault("LLM_SERVICE_URL", "http://llm-service:8000")
						}
						ecfg = embeddings.Config{
							BaseURL:      base,
							DefaultModel: shCfg.Vector.DefaultModel,
							Timeout:      5 * time.Second,
							EnableRedis:  shCfg.Vector.UseRedisCache,
							RedisAddr:    shCfg.Vector.RedisAddr,
							CacheTTL:     shCfg.Vector.CacheTTL,
							MaxLRU:       2048,
							// Use default chunking config
							// 使用默认的 chunking 配置
							Chunking: embeddings.DefaultChunkingConfig(),
						}
						logger.Info("Using legacy vector configuration for embeddings")
					}

					var cache embeddings.EmbeddingCache
					if ecfg.EnableRedis {
						if c, err := embeddings.NewRedisCache(ecfg.RedisAddr); err == nil {
							cache = c
						} else {
							logger.Warn("Embeddings Redis cache init failed", zap.Error(err))
						}
					}
					embeddings.Initialize(ecfg, cache)
					// Vector DB - auto-enable if configuration is present
					// Vector DB：配置存在时自动启用。
					vectorEnabled := shCfg.Vector.Enabled
					// If vector section is configured with host/port, assume enabled
					// Vector 段配置了 host/port 时，视为启用。
					if !vectorEnabled && (shCfg.Vector.Host == "qdrant" || shCfg.Vector.Port == 6333) && shCfg.Vector.TaskEmbeddings != "" {
						vectorEnabled = true
						logger.Info("Vector DB auto-enabled due to configuration presence")
					}
					if vectorEnabled && shCfg.Degradation.FallbackBehaviors["vector_search"] != "skip" {
						vcfg := vectordb.Config{
							Enabled:              true,
							Host:                 shCfg.Vector.Host,
							Port:                 shCfg.Vector.Port,
							TaskEmbeddings:       shCfg.Vector.TaskEmbeddings,
							Summaries:            shCfg.Vector.Summaries,
							ToolResults:          shCfg.Vector.ToolResults,
							Cases:                shCfg.Vector.Cases,
							DocumentChunks:       shCfg.Vector.DocumentChunks,
							TopK:                 shCfg.Vector.TopK,
							Threshold:            shCfg.Vector.Threshold,
							Timeout:              shCfg.Vector.Timeout,
							ExpectedEmbeddingDim: shCfg.Vector.ExpectedEmbeddingDim,
							MMREnabled:           shCfg.Vector.MmrEnabled,
							MMRLambda:            shCfg.Vector.MmrLambda,
							MMRPoolMultiplier:    shCfg.Vector.MmrPoolMultiplier,
						}
						if err := vectordb.ValidateAndInitialize(vcfg); err != nil {
							logger.Warn("Vector DB initialization with validation failed",
								zap.Error(err))
							// Fall back to initialization without validation
							// 回退到不做校验的初始化。
							vectordb.Initialize(vcfg)
						}
					} else {
						logger.Info("Vector DB disabled or set to skip by fallback")
					}

					// Initialize tracing from Shannon configuration
					// 从 Shannon 配置初始化 tracing
					tracingCfg := tracing.Config{
						Enabled:      shCfg.Tracing.Enabled,
						ServiceName:  shCfg.Tracing.ServiceName,
						OTLPEndpoint: shCfg.Tracing.OTLPEndpoint,
					}
					if err := tracing.Initialize(tracingCfg, logger); err != nil {
						logger.Warn("Failed to initialize tracing", zap.Error(err))
					}

					// Configure streaming ring capacity from config
					// 从配置设置 streaming ring 容量
					if shCfg.Streaming.RingCapacity > 0 {
						streaming.Configure(shCfg.Streaming.RingCapacity)
					}
				}
			} else {
				// Fallback to environment variables if Shannon config not available
				// Shannon 配置不可用时回退到环境变量
				if err := activities.InitializePolicyEngine(); err != nil {
					logger.Warn("Failed to initialize policy engine from environment", zap.Error(err))
				} else {
					// Register policy reload handler for .rego file changes
					// 为 .rego 文件变更注册 policy 热加载 handler
					if engine := activities.GetPolicyEngine(); engine != nil {
						configMgr.RegisterPolicyHandler(func() error {
							logger.Info("Reloading policy engine due to .rego file change")
							return engine.LoadPolicies()
						})
						logger.Info("Policy reload handler registered for .rego files (env fallback)")
					}
				}
			}
		}
	}()

	// Wait for config to be ready before creating service
	// 等待配置就绪后再创建 service
	<-cfgReady

	// Get session config from Shannon config
	// 从 Shannon 配置读取 session 配置
	var sessionCfg *session.ManagerConfig
	if shannonCfgMgr != nil {
		if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
			sessionCfg = &session.ManagerConfig{
				MaxHistory: shCfg.Session.MaxHistory,
				TTL:        shCfg.Session.TTL,
				CacheSize:  shCfg.Session.CacheSize,
			}
		}
	}

	// Create orchestrator service with session config
	// 使用 session 配置创建 orchestrator service
	orchestratorService, err := server.NewOrchestratorService(nil, dbClient, logger, sessionCfg)
	if err != nil {
		logger.Fatal("Failed to create orchestrator service", zap.Error(err))
	}
	// Provide typed Shannon config snapshot to server for defaults
	// 把带类型的 Shannon 配置快照提供给 server 作为默认值
	if shannonCfgMgr != nil {
		if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
			orchestratorService.SetShannonConfig(shCfg)
		}
	}

	// Provide workflow defaults from Shannon config/env at submission time
	// 在提交时提供来自 Shannon 配置/环境变量的 workflow 默认值
	orchestratorService.SetWorkflowDefaultsProvider(func() bool {
		bypass := workflowRuntime.BypassSingleResult
		// Try Shannon config if available
		// 若有 Shannon 配置则优先尝试
		if shannonCfgMgr != nil {
			if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
				bypass = shCfg.Workflow.BypassSingleResult
			}
		}
		// Environment overrides take highest precedence
		// 环境变量覆盖优先级最高。
		if v := os.Getenv("WORKFLOW_SYNTH_BYPASS_SINGLE"); v != "" {
			bypass = cfg.ParseBool(v)
		}
		return bypass
	})

	// Start gRPC server early (independent of Temporal readiness) and expose services
	// 尽早启动 gRPC server（不依赖 Temporal 就绪）并暴露服务。
	lis, err := net.Listen("tcp", ":50052")
	if err != nil {
		logger.Fatal("Failed to listen", zap.Error(err))
	}

	// Initialize authentication middleware (prefer waiting briefly for config)
	// 初始化 authentication middleware（尽量短暂等待配置）。
	var authMiddleware *authpkg.Middleware
	var authService *authpkg.Service
	var jwtManager *authpkg.JWTManager
	var shCfgForAuth *cfg.ShannonConfig

	// Wait for config to be ready (shannonCfgMgr is set in the goroutine)
	// 等待配置就绪（shannonCfgMgr 在 goroutine 中赋值）。
	select {
	case <-cfgReady:
		// Config is ready, shannonCfgMgr should be set
		// 配置已就绪，此时 shannonCfgMgr 应已赋值
		if shannonCfgMgr != nil {
			shCfgForAuth = shannonCfgMgr.GetConfig()
			logger.Info("Auth init using loaded config")
		}
	case <-time.After(5 * time.Second):
		// Timeout waiting for config
		// 等待配置 timeout
		logger.Warn("Auth init timeout waiting for config; using defaults")
	}
	if shCfgForAuth != nil {
		dbx := sqlx.NewDb(dbClient.GetDB(), "postgres")
		// CRITICAL: Use JWT_SECRET env var if set (must match gateway's JWT_SECRET)
		// This ensures gateway-signed JWTs can be validated by orchestrator
		// 关键：若设置了 JWT_SECRET 环境变量则必须使用它（需与 gateway 的 JWT_SECRET 一致），
		// 这样才能校验 gateway 签发的 JWT。
		jwtSecret := shCfgForAuth.Auth.JWTSecret
		if envSecret := os.Getenv("JWT_SECRET"); envSecret != "" {
			jwtSecret = envSecret
			logger.Info("JWT secret overridden by JWT_SECRET env var")
		}
		jwtManager = authpkg.NewJWTManager(jwtSecret, shCfgForAuth.Auth.AccessTokenExpiry, shCfgForAuth.Auth.RefreshTokenExpiry)
		authService = authpkg.NewService(dbx, logger, jwtSecret)
		authMiddleware = authpkg.NewMiddleware(authService, jwtManager, shCfgForAuth.Auth.SkipAuth)
		logger.Info("Auth middleware initialized from config",
			zap.Bool("skip_auth", shCfgForAuth.Auth.SkipAuth),
			zap.Bool("enabled", shCfgForAuth.Auth.Enabled))
	} else {
		// Fallback if config manager not available
		// 配置管理器不可用时的回退
		dbx := sqlx.NewDb(dbClient.GetDB(), "postgres")
		// Use JWT_SECRET env var if set, otherwise use a safe default
		// 若设置了 JWT_SECRET 环境变量则使用它，否则使用安全的默认值
		jwtSecret := getEnvOrDefault("JWT_SECRET", "change-this-to-a-secure-32-char-minimum-secret")
		jwtManager = authpkg.NewJWTManager(jwtSecret, 30*time.Minute, 7*24*time.Hour)
		authService = authpkg.NewService(dbx, logger, jwtSecret)
		authMiddleware = authpkg.NewMiddleware(authService, jwtManager, true)
		logger.Info("Auth middleware initialized with defaults (skip_auth=true)")
	}

	// Register minimal HTTP auth endpoints on the admin mux
	// 在 admin mux 上注册最小化的 HTTP auth 端点
	httpapi.NewAuthHTTPHandler(authService, logger).RegisterRoutes(httpMux)

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(authMiddleware.UnaryServerInterceptor()),
	)
	// Register orchestrator service and session service
	// 注册 orchestrator service 与 session service
	server.RegisterOrchestratorServiceServer(grpcServer, orchestratorService)
	sessionService := server.NewSessionService(orchestratorService.SessionManager(), logger)
	server.RegisterSessionServiceServer(grpcServer, sessionService)
	// Register streaming gRPC service (backed by in-process manager)
	// 注册 streaming gRPC service（由进程内 manager 支撑）
	streamingSvc := server.NewStreamingService(streaming.Get(), logger)
	orchpb.RegisterStreamingServiceServer(grpcServer, streamingSvc)
	reflection.Register(grpcServer)

	go func() {
		logger.Info("Orchestrator service listening", zap.String("address", ":50052"))
		if err := grpcServer.Serve(lis); err != nil {
			logger.Fatal("Failed to serve", zap.Error(err))
		}
	}()

	// Create and start Health system (augment configuration from Shannon config)
	// 创建并启动 Health 系统（用 Shannon 配置补充配置项）
	agentAddr := getEnvOrDefault("AGENT_CORE_ADDR", "agent-core:50051")
	llmBase := getEnvOrDefault("LLM_SERVICE_URL", "http://llm-service:8000")

	// Create health configuration from Shannon config
	// 从 Shannon 配置创建 health 配置
	var healthConfig *health.HealthConfiguration
	if shannonCfgMgr != nil {
		if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
			// Convert Shannon health config to health manager config
			// 把 Shannon 的 health 配置转换为 health manager 配置
			healthConfig = buildHealthConfig(shCfg)

			// Update endpoints and port from config (only if not already set via env var)
			// 从配置更新端点和端口（仅在未通过环境变量设置时）。
			if shCfg.Health.Port > 0 {
				healthPort = shCfg.Health.Port
			} else if shCfg.Service.HealthPort > 0 {
				healthPort = shCfg.Service.HealthPort
			}
			if s := shCfg.Agents.AgentCoreEndpoint; s != "" && os.Getenv("AGENT_CORE_ADDR") == "" {
				agentAddr = s
			}
			if s := shCfg.Agents.LLMServiceEndpoint; s != "" && os.Getenv("LLM_SERVICE_URL") == "" {
				llmBase = s
			}
		}
	}

	// Apply configuration to existing health manager
	// 把配置应用到已存在的 health manager
	if healthConfig != nil {
		_ = hm.UpdateConfiguration(healthConfig)
	}

	// Register configuration change callbacks
	// 注册配置变更回调
	if shannonCfgMgr != nil {
		shannonCfgMgr.RegisterCallback(func(oldConfig, newConfig *cfg.ShannonConfig) error {
			// Update health configuration
			// 更新 health 配置
			newHealthConfig := buildHealthConfig(newConfig)

			// Update health manager configuration
			// 更新 health manager 配置
			if err := hm.UpdateConfiguration(newHealthConfig); err != nil {
				logger.Error("Failed to update health configuration", zap.Error(err))
			}

			// Check for policy configuration changes and reload policy engine
			// 检查 policy 配置是否变更，并重新加载 policy engine
			policyChanged := oldConfig.Policy.Enabled != newConfig.Policy.Enabled ||
				oldConfig.Policy.Mode != newConfig.Policy.Mode ||
				oldConfig.Policy.Path != newConfig.Policy.Path ||
				oldConfig.Policy.FailClosed != newConfig.Policy.FailClosed ||
				oldConfig.Policy.Environment != newConfig.Policy.Environment

			if policyChanged {
				logger.Info("Policy configuration changed, reinitializing policy engine",
					zap.Bool("old_enabled", oldConfig.Policy.Enabled),
					zap.Bool("new_enabled", newConfig.Policy.Enabled),
					zap.String("old_mode", oldConfig.Policy.Mode),
					zap.String("new_mode", newConfig.Policy.Mode),
				)

				if err := activities.InitializePolicyEngineFromShannonConfig(&newConfig.Policy); err != nil {
					logger.Error("Failed to reinitialize policy engine after config change", zap.Error(err))
					return err
				}
			}

			return nil
		})
	}

	// Redis v9 client for daemon hub (hoisted for use by Temporal registry)
	// 供 daemon hub 使用的 Redis v9 客户端（提升到外层，供 Temporal registry 复用）。
	var v9Client *redisv9.Client

	// Register remaining health checkers now that dependencies are available
	// Redis checker from session manager
	// 依赖就绪后注册其余健康检查器：Redis 检查器（来自 session manager）。
	if orchestratorService != nil && orchestratorService.SessionManager() != nil {
		if rw := orchestratorService.SessionManager().RedisWrapper(); rw != nil {
			rc := health.NewRedisHealthChecker(rw.GetClient(), rw, logger)
			_ = hm.RegisterChecker(rc)

			// Initialize streaming manager with Redis client
			// 使用 Redis client 初始化 streaming manager
			streaming.InitializeRedis(rw.GetClient(), logger)
			logger.Info("Initialized streaming manager with Redis Streams")

			// Create a go-redis/v9 client for daemon hub
			// 为 daemon hub 创建 go-redis/v9 client
			redisAddr := os.Getenv("REDIS_ADDR")
			if redisAddr == "" {
				redisAddr = "redis:6379"
			}
			redisPassword := os.Getenv("REDIS_PASSWORD")
			v9Client = redisv9.NewClient(&redisv9.Options{
				Addr:         redisAddr,
				Password:     redisPassword,
				DB:           0,
				DialTimeout:  5 * time.Second,
				ReadTimeout:  3 * time.Second,
				WriteTimeout: 3 * time.Second,
			})
			if err := v9Client.Ping(context.Background()).Err(); err != nil {
				logger.Warn("Failed to connect Redis (v9)",
					zap.String("redis_addr", redisAddr),
					zap.Error(err))
				v9Client = nil
			}
		}
	}

	// Agent Core checker (best-effort)
	// Agent Core 健康检查（尽力而为）。
	if agentAddr != "" {
		// Use dns:/// prefix for proper gRPC name resolution
		// 使用 dns:/// 前缀，让 gRPC 正确解析服务名。
		target := agentAddr
		if !strings.Contains(target, "://") {
			target = "dns:///" + target
		}
		conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			client := agentpb.NewAgentServiceClient(conn)
			ac := health.NewAgentCoreHealthChecker(client, conn, logger)
			_ = hm.RegisterChecker(ac)
		} else {
			logger.Warn("Agent Core health dial failed", zap.Error(err))
		}
	}

	// LLM service checker
	// LLM service 健康检查器
	lc := health.NewLLMServiceHealthChecker(llmBase, logger)
	_ = hm.RegisterChecker(lc)
	logger.Info("Health checkers registered; starting gRPC setup")

	// Start Prometheus metrics endpoint on configured port
	// 在配置的端口上启动 Prometheus 指标端点
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		port := cfg.MetricsPort(2112)
		addr := ":" + fmt.Sprintf("%d", port)
		logger.Info("Metrics server listening", zap.String("address", addr))
		if err := http.ListenAndServe(addr, nil); err != nil {
			logger.Error("Failed to start metrics server", zap.Error(err))
		}
	}()

	// Initialize Temporal client and worker in background
	// 在后台初始化 Temporal client 与 worker
	var w worker.Worker
	go func() {
		host := getEnvOrDefault("TEMPORAL_HOST", "temporal:7233")
		// TCP pre-check
		// TCP 预检
		for i := 1; i <= 60; i++ {
			c, err := net.DialTimeout("tcp", host, 2*time.Second)
			if err == nil {
				_ = c.Close()
				break
			}
			logger.Warn("Waiting for Temporal TCP endpoint", zap.String("host", host), zap.Int("attempt", i))
			time.Sleep(1 * time.Second)
		}
		// Dial SDK with retry
		// 带 retry 地 dial SDK
		var tClient client.Client
		var err error
		for attempt := 1; ; attempt++ {
			tClient, err = client.Dial(client.Options{HostPort: host, Logger: temporal.NewZapAdapter(logger)})
			if err == nil {
				break
			}
			delay := min(time.Duration(attempt), 15)
			logger.Warn("Temporal not ready, retrying", zap.Int("attempt", attempt), zap.String("host", host), zap.Duration("sleep", delay*time.Second), zap.Error(err))
			time.Sleep(delay * time.Second)
		}
		orchestratorService.SetTemporalClient(tClient)
		// Wire Temporal client to streaming services for first-event validation
		// 把 Temporal client 接到 streaming 服务，用于首个 event 的校验。
		streamingSvc.SetTemporalClient(tClient)
		streamingHandler.SetTemporalClient(tClient)

		// Create and wire schedule manager
		// 创建并接线 schedule manager
		scheduleConfig := &schedules.Config{
			MaxPerUser:          getEnvOrDefaultInt("SCHEDULE_MAX_PER_USER", 50),
			MinCronIntervalMins: getEnvOrDefaultInt("SCHEDULE_MIN_INTERVAL_MINS", 60),
			MaxBudgetPerRunUSD:  getEnvOrDefaultFloat("SCHEDULE_MAX_BUDGET_USD", 10.0),
		}
		scheduleManager := schedules.NewManager(tClient, dbClient.GetDB(), scheduleConfig, logger)
		orchestratorService.SetScheduleManager(scheduleManager)
		logger.Info("Schedule manager initialized and wired to orchestrator service",
			zap.Int("max_per_user", scheduleConfig.MaxPerUser),
			zap.Int("min_interval_mins", scheduleConfig.MinCronIntervalMins),
			zap.Float64("max_budget_usd", scheduleConfig.MaxBudgetPerRunUSD),
		)

		// Run orphan detection on startup to clean up stale schedule records
		// 启动时执行孤儿检测，清理残留的 schedule 记录。
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			orphanedIDs, err := scheduleManager.DetectAndCleanOrphanedSchedules(ctx)
			if err != nil {
				logger.Warn("Failed to detect orphaned schedules on startup", zap.Error(err))
			} else if len(orphanedIDs) > 0 {
				logger.Info("Cleaned up orphaned schedules on startup",
					zap.Int("count", len(orphanedIDs)),
					zap.Any("ids", orphanedIDs),
				)
			}
		}()

		// After Temporal client is ready, start Approvals HTTP API if configured
		// Temporal client 就绪后，按配置启动 Approvals HTTP API。
		approvalsToken := getEnvOrDefault("APPROVALS_AUTH_TOKEN", "")
		// Register approvals endpoint on the shared admin mux (same port as health)
		// 在共享 admin mux 上注册 approvals 端点（与 health 同端口）
		httpapi.NewApprovalHandler(tClient, logger, approvalsToken).RegisterRoutes(httpMux)
		logger.Info("Approvals API registered on admin HTTP server", zap.Int("port", healthPort), zap.String("path", "/approvals/decision"))

		// Register daemon reply signal endpoint (gateway calls this to signal scheduled workflows)
		// 注册 daemon 回复 signal 端点（gateway 通过它唤醒定时 task 对应的 workflow）。
		httpapi.NewDaemonSignalHandler(tClient, logger, approvalsToken).RegisterRoutes(httpMux)
		logger.Info("Daemon signal API registered on admin HTTP server", zap.Int("port", healthPort), zap.String("path", "/daemon/signal"))

		// Register generic event ingestion endpoint for services (Python LLM, etc.)
		// 为各服务（Python LLM 等）注册通用 event 摄取端点
		eventsToken := getEnvOrDefault("EVENTS_AUTH_TOKEN", approvalsToken)
		httpapi.NewIngestHandler(logger, eventsToken).RegisterRoutes(httpMux)
		logger.Info("Events ingest API registered on admin HTTP server", zap.Int("port", healthPort), zap.String("path", "/events"))

		// Register timeline builder endpoint on admin HTTP mux
		// 在 admin HTTP mux 上注册 timeline 构建端点
		httpapi.NewTimelineHandler(tClient, dbClient, logger).RegisterRoutes(httpMux)
		logger.Info("Timeline API registered on admin HTTP server", zap.Int("port", healthPort), zap.String("path", "/timeline"))

		// Create workers (single queue or priority queues)
		// 创建 worker（单队列或优先级队列）
		priorityQueues := strings.EqualFold(os.Getenv("PRIORITY_QUEUES"), "on") || os.Getenv("PRIORITY_QUEUES") == "1" || strings.EqualFold(os.Getenv("PRIORITY_QUEUES"), "true")

		// Create and configure registry once
		// 一次性创建并配置 registry
		registryConfig := &registry.RegistryConfig{
			EnableBudgetedWorkflows:  true,
			EnableStreamingWorkflows: true,
			EnableApprovalWorkflows:  true,
		}
		// Wire typed budget defaults and feature flags from shannon config
		// 从 shannon 配置接线带类型的 budget 默认值与 feature flag
		if shannonCfgMgr != nil {
			if shCfg := shannonCfgMgr.GetConfig(); shCfg != nil {
				if shCfg.Session.TokenBudgetPerTask > 0 {
					registryConfig.DefaultTaskBudget = shCfg.Session.TokenBudgetPerTask
				}
				// Optional: set a session budget heuristic
				// 可选：设置 session budget 的启发式规则。
				if shCfg.Session.TokenBudgetPerTask > 0 {
					registryConfig.DefaultSessionBudget = shCfg.Session.TokenBudgetPerTask * 4
				}
			}
		}
		// Wire Temporal client for schedule management
		// 为 schedule 管理接线 Temporal client
		registryConfig.TemporalClient = tClient
		// Wire Daemon Hub for scheduled daemon dispatch
		// 为定时 daemon 派发接线 Daemon Hub
		if v9Client != nil {
			registryConfig.DaemonHub = daemon.NewHub(v9Client, logger)
		}
		/*
			[CH13][!防学歪] 预算是「进程内计数 + 进程外流水」的混合账本：计数在内存里，流水写库，两者从不互相校正；照抄到多副本部署会直接失效。
			 1. 这样妥协的原因：为了省掉每次预检一次数据库往返，额度累计放在内存 map 里，只有用量流水落库；单进程单队列时这是划算的。
			 2. 照抄会出什么问题：四个队列 worker 就是四份计数，多副本更是各算各的——同一个用户的额度被放大若干倍，配额形同虚设；进程重启计数归零，长任务能反复透支。
			 3. 标准做法：账本放共享存储（Redis 计数器或数据库带条件的原子更新），预检与扣账走同一次原子操作，本地只留缓存。
			 4. 判断依据：凡是花掉就回不来的资源（token、额度、并发席位），计数必须与消费方同生命周期；放在进程内等于把配额交给了重启。
		*/
		orchestratorRegistry := registry.NewOrchestratorRegistry(
			registryConfig,
			logger,
			dbClient.GetDB(),
			orchestratorService.SessionManager(),
		)

		/*
			[CH13][★核心] worker 的数量由队列数决定：默认一个队列一个 worker，开了优先级队列就是四个，每个 worker 都完整注册同一套 workflow 与活动。
			 1. 机制：注册表只建一次，但注册函数对每个 worker 各调一次；注册函数内部每次都会新建一份活动集合，其中包含预算账本。
			 2. 收益：优先级隔离靠换队列名实现而不是加参数——低优先级任务堵在低优先级队列，不影响高优先级出队，灰度也靠换队列。
			 3. 代价：同一进程里的四份活动集合各自持有一份内存账本，额度计数不共享；任务被哪个队列消费，就只在那份账本上累加。
			 4. 状态：worker 的并发上限来自环境变量，默认十活动十工作流；重启后没跑完的任务由 Temporal 重新投递，但那几份账本从零开始。
		*/
		startWorker := func(queue string, actSize, wfSize int) worker.Worker {
			wk := worker.New(tClient, queue, worker.Options{
				MaxConcurrentActivityExecutionSize:     actSize,
				MaxConcurrentWorkflowTaskExecutionSize: wfSize,
			})
			if err := orchestratorRegistry.RegisterWorkflows(wk); err != nil {
				logger.Error("Failed to register workflows", zap.String("queue", queue), zap.Error(err))
			}
			if err := orchestratorRegistry.RegisterActivities(wk); err != nil {
				logger.Error("Failed to register activities", zap.String("queue", queue), zap.Error(err))
			}
			go func(q string) {
				logger.Info("Temporal worker started", zap.String("queue", q))
				if err := wk.Run(worker.InterruptCh()); err != nil {
					logger.Error("Temporal worker exited with error", zap.String("queue", q), zap.Error(err))
				}
			}(queue)
			return wk
		}

		if priorityQueues {
			// Read concurrency from env (defaults shown)
			// 从环境变量读取并发数（括号内为默认值）
			ca := getEnvOrDefaultInt("WORKER_ACT_CRITICAL", 12)
			cw := getEnvOrDefaultInt("WORKER_WF_CRITICAL", 12)
			ha := getEnvOrDefaultInt("WORKER_ACT_HIGH", 10)
			hw := getEnvOrDefaultInt("WORKER_WF_HIGH", 10)
			na := getEnvOrDefaultInt("WORKER_ACT_NORMAL", 8)
			nw := getEnvOrDefaultInt("WORKER_WF_NORMAL", 8)
			la := getEnvOrDefaultInt("WORKER_ACT_LOW", 4)
			lw := getEnvOrDefaultInt("WORKER_WF_LOW", 4)

			logger.Info("🚀 Priority queue mode enabled - starting workers for multiple priority levels",
				zap.String("mode", "PRIORITY_QUEUES"),
				zap.Int("critical_activities", ca),
				zap.Int("critical_workflows", cw),
				zap.Int("high_activities", ha),
				zap.Int("high_workflows", hw),
				zap.Int("normal_activities", na),
				zap.Int("normal_workflows", nw),
				zap.Int("low_activities", la),
				zap.Int("low_workflows", lw),
			)

			_ = startWorker("shannon-tasks-critical", ca, cw)
			_ = startWorker("shannon-tasks-high", ha, hw)
			w = startWorker("shannon-tasks", na, nw) // normal 注：normal 队列
			_ = startWorker("shannon-tasks-low", la, lw)
		} else {
			// Single-queue mode
			// 单队列模式
			sa := getEnvOrDefaultInt("WORKER_ACT", 10)
			sw := getEnvOrDefaultInt("WORKER_WF", 10)

			logger.Info("📦 Single queue mode - all tasks use default priority",
				zap.String("mode", "SINGLE_QUEUE"),
				zap.String("queue", "shannon-tasks"),
				zap.Int("activities", sa),
				zap.Int("workflows", sw),
			)

			w = startWorker("shannon-tasks", sa, sw)
		}
	}()

	// Handle graceful shutdown
	// 处理优雅关闭
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	logger.Info("Shutting down orchestrator service")

	// Graceful shutdown
	// 优雅关闭
	grpcServer.GracefulStop()
	if w != nil {
		w.Stop()
	}

	// Stop degradation manager and other background services
	// 停止 degradation manager 及其他后台服务
	if orchestratorService != nil {
		if err := orchestratorService.Shutdown(); err != nil {
			logger.Error("Failed to shutdown orchestrator service", zap.Error(err))
		}
	}

	// Config manager runs async and will stop when context is cancelled
	// 配置管理器异步运行，context 取消后即停止
}

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvOrDefaultInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intVal, err := strconv.Atoi(value); err == nil {
			return intVal
		}
	}
	return defaultValue
}

func splitSearchPaths(value string) []string {
	parts := strings.Split(value, string(os.PathListSeparator))
	paths := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			paths = append(paths, trimmed)
		}
	}
	return paths
}

func getEnvOrDefaultFloat(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatValue, err := strconv.ParseFloat(value, 64); err == nil {
			return floatValue
		}
	}
	return defaultValue
}

func buildHealthConfig(shCfg *cfg.ShannonConfig) *health.HealthConfiguration {
	hc := &health.HealthConfiguration{
		Enabled:       shCfg.Health.Enabled,
		CheckInterval: shCfg.Health.CheckInterval,
		GlobalTimeout: shCfg.Health.Timeout,
		Checks:        make(map[string]health.CheckConfig, len(shCfg.Health.Checks)),
	}
	// Convert per-check configuration
	// 转换每一项检查的配置
	for name, checkCfg := range shCfg.Health.Checks {
		hc.Checks[name] = health.CheckConfig{
			Enabled:  checkCfg.Enabled,
			Critical: checkCfg.Critical,
			Timeout:  checkCfg.Timeout,
			Interval: checkCfg.Interval,
		}
	}
	return hc
}
