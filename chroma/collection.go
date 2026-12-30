package chroma

import (
	"context"
	"fmt"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
	"github.com/amikos-tech/chroma-go/pkg/embeddings"

	"github.com/tx7do/go-crud/vector"
)

// HasCollection 判断集合是否存在。
func (c *Client) HasCollection(ctx context.Context, name string) (bool, error) {
	if err := c.guardService(); err != nil {
		return false, err
	}
	if name == "" {
		return false, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if _, err := c.cli.GetCollection(ctx, name); err != nil {
		if isNotFoundErr(err) {
			return false, nil
		}
		return false, wrapError(err, ErrRequestFailed)
	}
	return true, nil
}

// CreateCollection 创建集合。
//
// dimension 与 metric 决定向量配置（cosine / l2 / dot；Chroma HNSW 空间），
// 与 vector.DistanceMetric 契约对齐。dimension 为 0 时由首次写入推断
// （Chroma 无显式维度声明，此参数仅写入集合元数据供校验用）。
func (c *Client) CreateCollection(ctx context.Context, name string, dimension int, metric vector.DistanceMetric, metadata map[string]any) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}

	opts := make([]chroma.CreateCollectionOption, 0, 5)
	// 显式提供零依赖本地 EF：SDK 默认会创建 ONNX EF 并下载运行库/模型
	//（网络受限环境长时间阻塞）。本模块写入路径始终显式携带向量，EF 仅是
	// schema 形态要求，哈希占位即可（勿用于真实语义检索）。
	opts = append(opts, chroma.WithEmbeddingFunctionCreate(
		embeddings.NewConsistentHashEmbeddingFunction(),
	))
	switch metric {
	case vector.MetricEuclidean:
		opts = append(opts, chroma.WithHNSWSpaceCreate(embeddings.L2))
	case vector.MetricDotProduct:
		opts = append(opts, chroma.WithHNSWSpaceCreate(embeddings.IP))
	default:
		opts = append(opts, chroma.WithHNSWSpaceCreate(embeddings.COSINE))
	}

	md := map[string]any{}
	if dimension > 0 {
		md[MetadataKeyDimension] = int64(dimension)
	}
	if metric != "" {
		md[MetadataKeyDistance] = metricSpace(metric)
	}
	for k, v := range metadata {
		md[k] = fmt.Sprintf("%v", v) // 扩展元数据统一字符串化，避免类型歧义
	}
	if len(md) > 0 {
		opts = append(opts, chroma.WithCollectionMetadataMapCreateStrict(md))
	}

	if _, err := c.cli.CreateCollection(ctx, name, opts...); err != nil {
		return wrapError(err, ErrCreateIndex)
	}
	return nil
}

// EnsureCollection 集合不存在时创建（幂等）。
func (c *Client) EnsureCollection(ctx context.Context, name string, dimension int, metric vector.DistanceMetric, metadata map[string]any) error {
	exists, err := c.HasCollection(ctx, name)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return c.CreateCollection(ctx, name, dimension, metric, metadata)
}

// DeleteCollection 删除集合（幂等：不存在视为成功）。
func (c *Client) DeleteCollection(ctx context.Context, name string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if err := c.cli.DeleteCollection(ctx, name); err != nil {
		if isNotFoundErr(err) {
			return nil
		}
		return wrapError(err, ErrDeleteIndex)
	}
	return nil
}

// collection 取集合句柄（不存在时返回 ErrIndexNotFound）。
func (c *Client) collection(ctx context.Context, name string) (chroma.Collection, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if name == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	col, err := c.cli.GetCollection(ctx, name)
	if err != nil {
		return nil, wrapError(err, ErrGetDocument)
	}
	return col, nil
}

// CountDocuments 集合文档总数。
func (c *Client) CountDocuments(ctx context.Context, name string) (int64, error) {
	col, err := c.collection(ctx, name)
	if err != nil {
		return 0, err
	}
	n, err := col.Count(ctx)
	if err != nil {
		return 0, wrapError(err, ErrGetDocument)
	}
	return int64(n), nil
}

// metricSpace 把统一距离度量映射为 Chroma 空间名（HNSW）。
func metricSpace(metric vector.DistanceMetric) string {
	switch metric {
	case vector.MetricEuclidean:
		return "l2"
	case vector.MetricDotProduct:
		return "ip"
	default:
		return "cosine" // MetricCosine 及默认
	}
}

// toChromaEmbeddings 把 []float32 向量包装为 SDK 嵌入。
func toChromaEmbeddings(vectors [][]float32) []embeddings.Embedding {
	out := make([]embeddings.Embedding, 0, len(vectors))
	for _, v := range vectors {
		out = append(out, embeddings.NewEmbeddingFromFloat32(v))
	}
	return out
}
