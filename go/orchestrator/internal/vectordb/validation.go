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
func (c *Client) ValidateEmbeddingDimensions(ctx context.Context) error {
	if c == nil || !c.cfg.Enabled {
		return nil
	}

	// [SG2:go6.vectordb.dimension-validation-scope] 启动时只做一件事：读集合元信息里的向量维度，和配置的 expected_embedding_dim 比一比。
	// 只查 TaskEmbeddings 与 Summaries（后者非空才查），decomposition_patterns 不在名单；expectedDim<=0 时整段跳过，等于校验被配置关掉。
	// 未启用（c==nil 或 !Enabled）直接返回 nil，所以「没校验」和「校验通过」在返回值上一样。
	collections := []string{c.cfg.TaskEmbeddings}
	if c.cfg.Summaries != "" {
		collections = append(collections, c.cfg.Summaries)
	}

	for _, collection := range collections {
		info, err := c.getCollectionInfo(ctx, collection)
		if err != nil {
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
	// [SG2:go6.vectordb.validation-advisory] 维度校验是建议性的：getCollectionInfo 失败只打一条 Warn 就 continue，把「查不到」当成「没问题」。
	// 真判出不一致时返回 DimensionMismatchError，但 main.go 收到后只 Warn 一句就调 vectordb.Initialize(vcfg) 无校验启动，进程照常跑。
	// 后果推到运行时：写入在第一次 upsert 被 Qdrant 拒（非 2xx 只回状态码），召回在 search 报错后被 activities 吞成空结果；只有启动日志里那条 Warn 留证。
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
