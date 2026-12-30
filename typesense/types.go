package typesense

import (
	api "github.com/typesense/typesense-go/v4/typesense/api"
)

// SearchResult 检索的结构化结果（列表与全文检索共用端点）。
//
// Total 取响应 Found：Typesense 返回匹配文档的精确总数
// （非估算；深度分页受服务端 pagination_threshold 约束，默认 50000 行）。
type SearchResult[DTO any] struct {
	// Items 命中文档解码后的 DTO 列表。
	Items []*DTO

	// Total 匹配文档精确总数（响应 Found）。
	Total int64

	// FacetDistribution facet 分布：facet 名 → 值 → 计数（请求 Facets 后返回）。
	FacetDistribution map[string]map[string]int64

	// RawHits 原始命中（含 Highlight 高亮块等，供进阶消费）。
	RawHits []api.SearchResultHit

	// Response SDK 原始响应（processingTimeMs / found_docs 等）。
	Response *api.SearchResult
}

// decodeFacetCounts 把响应 facet_counts 解码为分布表。
func decodeFacetCounts(facetCounts *[]api.FacetCounts) map[string]map[string]int64 {
	if facetCounts == nil || len(*facetCounts) == 0 {
		return nil
	}
	dist := make(map[string]map[string]int64, len(*facetCounts))
	for _, fc := range *facetCounts {
		if fc.FieldName == nil || fc.Counts == nil {
			continue
		}
		values := make(map[string]int64, len(*fc.Counts))
		for _, c := range *fc.Counts {
			if c.Value == nil || c.Count == nil {
				continue
			}
			values[*c.Value] = int64(*c.Count)
		}
		dist[*fc.FieldName] = values
	}
	if len(dist) == 0 {
		return nil
	}
	return dist
}
