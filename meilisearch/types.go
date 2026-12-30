package meilisearch

import (
	"encoding/json"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

// SearchResult 全文检索（/indexes/{uid}/search）的结构化结果。
//
// Total 语义随分页模式不同（Meilisearch 官方契约）：
//   - page/hitsPerPage 分页 → 精确总数（exhaustive），TotalIsExact=true
//   - offset/limit 分页   → 估算总数（estimated，优先相关性），TotalIsExact=false
type SearchResult[DTO any] struct {
	// Items 命中文档解码后的 DTO 列表。
	Items []*DTO

	// Total 匹配总数（精确或估算，见 TotalIsExact）。
	Total int64

	// TotalIsExact Total 是否为精确值（page 分页时 true）。
	TotalIsExact bool

	// FacetDistribution facet 分布：facet 名 → 值 → 计数（请求 Facets 后返回）。
	FacetDistribution map[string]map[string]int64

	// FacetStats facet 数值统计原始 JSON（min/max 等）。
	FacetStats json.RawMessage

	// RawHits 原始命中（含 _formatted 高亮变体等，供进阶消费）。
	RawHits []meilisearch.Hit

	// Response SDK 原始响应（processingTimeMs / page / totalPages 等）。
	Response *meilisearch.SearchResponse
}

// decodeFacetDistribution 把响应中的 facetDistribution 原始 JSON 解码为分布表。
func decodeFacetDistribution(raw json.RawMessage) map[string]map[string]int64 {
	if len(raw) == 0 {
		return nil
	}
	dist := make(map[string]map[string]int64)
	if err := json.Unmarshal(raw, &dist); err != nil {
		return nil
	}
	return dist
}
