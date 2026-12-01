package vectordb

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"go.uber.org/zap"
)

// DimensionMismatchError is returned when embedding dimensions don't match collection dimensions
// embedding 维度与集合维度不一致时返回 DimensionMismatchError
type DimensionMismatchError struct {
	Collection        string
	ExpectedDimension int
	ReceivedDimension int
	SuggestedAction   string
}

func (e DimensionMismatchError) Error() string {
	return fmt.Sprintf("dimension mismatch for collection %s: expected %d, got %d. %s",
		e.Collection, e.ExpectedDimension, e.ReceivedDimension, e.SuggestedAction)
}

// ValidateEmbeddingDimensions checks if the embedding dimensions match the collection configuration
// ValidateEmbeddingDimensions 检查 embedding 维度是否与集合配置一致
/*
[CH08][导读] 142 行只做一件事：启动时问 Qdrant 一句「你这个集合是多少维」，和配置里的 expected_embedding_dim 比一比。
 1. 角色：读集合元信息（getCollectionInfo 读 config.params.vectors.size），与 ExpectedEmbeddingDim 比较；只检查 TaskEmbeddings 和 Summaries，decomposition_patterns 不在检查范围。
 2. 必看：expectedDim > 0 才比较（validation.go:50），等于 0 等于关掉校验；失败时 getCollectionInfo 报错只 Warn 然后 continue，把「查不到」当成「没问题」。
 3. 可跳过：DimensionMismatchError 的 Error() 文本与 getCollectionInfo 的 JSON 解析结构，照表扫一眼即可。
 4. 上下游：上游 go/orchestrator/main.go:340 的 ValidateAndInitialize → 本文件 → 下游 main.go:345 在失败后调 Initialize 重来一遍。
*/
func (c *Client) ValidateEmbeddingDimensions(ctx context.Context) error {
	if c == nil || !c.cfg.Enabled {
		return nil
	}

	collections := []string{c.cfg.TaskEmbeddings}
	if c.cfg.Summaries != "" {
		collections = append(collections, c.cfg.Summaries)
	}

	for _, collection := range collections {
		info, err := c.getCollectionInfo(ctx, collection)
		if err != nil {
			/*
				[CH08][!坑点] 维度校验是「建议性」的：查询失败只记 Warn 继续，校验失败又被 main.go 的兜底路径绕过，最后只有一条 Warn 留在日志里。
				 1. 触发条件：Qdrant 还没起来、集合还没建、或者 embedding 模型换了（text-embedding-3-small 是 1536，换 ada-002 也是 1536，换 bge-m3 就是 1024）。
				 2. 静默后果：main.go:340-346 收到 DimensionMismatchError 后打一条 Warn，然后直接 vectordb.Initialize(vcfg) 无校验启动；写入会在第一次 upsert 时被 Qdrant 拒（400），召回则在 search 里报错并被 activities 吞成空结果。
				 3. 业界对照：pgvector 用列类型 vector(1536) 把维度写进 schema，插入即失败，错在写入那一刻而不是在启动日志里；这里把约束做成了运行时检查，还给了绕过通道。
				 4. 规避：校验失败就退出进程（fail-fast），或把维度写进集合命名（task_embeddings_1536），让不同模型天然不共用一个集合。
			*/
			c.log.Warn("Failed to get collection info during validation",
				zap.String("collection", collection),
				zap.Error(err))
			continue
		}

		// Check if dimensions match configured expectations
		// 检查维度是否与配置的期望一致
		expectedDim := c.cfg.ExpectedEmbeddingDim
		if expectedDim > 0 && info.VectorSize != expectedDim {
			return DimensionMismatchError{
				Collection:        collection,
				ExpectedDimension: expectedDim,
				ReceivedDimension: info.VectorSize,
				SuggestedAction:   "Check embedding model configuration or recreate collection with correct dimensions",
			}
		}

		c.log.Info("Collection dimension validated",
			zap.String("collection", collection),
			zap.Int("dimension", info.VectorSize))
	}

	return nil
}

// CollectionInfo holds basic information about a Qdrant collection
// CollectionInfo 保存 Qdrant 集合的基本信息
type CollectionInfo struct {
	Name        string
	VectorSize  int
	PointsCount int64
}

// getCollectionInfo retrieves collection information from Qdrant
// getCollectionInfo 从 Qdrant 读取 collection 信息
func (c *Client) getCollectionInfo(ctx context.Context, collection string) (*CollectionInfo, error) {
	url := fmt.Sprintf("%s/collections/%s", c.base, collection)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpw.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to get collection info: status %d", resp.StatusCode)
	}

	var result struct {
		Result struct {
			Status        string `json:"status"`
			PointsCount   int64  `json:"points_count"`
			VectorsCount  int64  `json:"vectors_count"`
			SegmentsCount int    `json:"segments_count"`
			Config        struct {
				Params struct {
					Vectors struct {
						Size     int    `json:"size"`
						Distance string `json:"distance"`
					} `json:"vectors"`
				} `json:"params"`
			} `json:"config"`
		} `json:"result"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	return &CollectionInfo{
		Name:        collection,
		VectorSize:  result.Result.Config.Params.Vectors.Size,
		PointsCount: result.Result.PointsCount,
	}, nil
}

// ValidateAndInitialize validates dimensions and initializes the client
// ValidateAndInitialize 校验维度并初始化客户端
func ValidateAndInitialize(cfg Config) error {
	Initialize(cfg)

	client := Get()
	if client == nil {
		return fmt.Errorf("failed to initialize vectordb client")
	}

	// Validate dimensions if configured
	// 若已配置则校验维度
	if cfg.ExpectedEmbeddingDim > 0 {
		if err := client.ValidateEmbeddingDimensions(context.Background()); err != nil {
			return fmt.Errorf("embedding dimension validation failed: %w", err)
		}
	}

	return nil
}
