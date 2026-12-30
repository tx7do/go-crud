package meilisearch

import (
	"context"
	"errors"
	"fmt"

	"github.com/tx7do/go-wind/log"

	meilisearch "github.com/meilisearch/meilisearch-go"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/query"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// SearchOption 全文检索附加选项（高亮 / Facet / 匹配策略等）。
type SearchOption func(o *meilisearch.SearchRequest)

// WithHighlight 高亮命中文本（_formatted 字段内生效）。
func WithHighlight(attributes []string, preTag, postTag string) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.AttributesToHighlight = attributes
		o.HighlightPreTag = preTag
		o.HighlightPostTag = postTag
	}
}

// WithCrop 截断长字段（_formatted 字段内生效）。
func WithCrop(attributes []string, length int64, marker string) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.AttributesToCrop = attributes
		o.CropLength = length
		o.CropMarker = marker
	}
}

// WithFacets 返回 facet 分布（属性须已配置 filterableAttributes）。
func WithFacets(facets ...string) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.Facets = facets
	}
}

// WithMatchingStrategy 设置匹配策略（last / all / frequency）。
func WithMatchingStrategy(strategy meilisearch.MatchingStrategy) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.MatchingStrategy = strategy
	}
}

// WithAttributesToSearchOn 限定本次检索的字段子集。
func WithAttributesToSearchOn(attributes []string) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.AttributesToSearchOn = attributes
	}
}

// WithDistinct 设置去重字段（须已配置 filterableAttributes）。
func WithDistinct(attribute string) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.Distinct = attribute
	}
}

// WithRankingScoreThreshold 设置相关性分数下限（0.0-1.0）。
func WithRankingScoreThreshold(threshold float64) SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.RankingScoreThreshold = threshold
	}
}

// WithShowRankingScore 在命中中附带相关性分数。
func WithShowRankingScore() SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.ShowRankingScore = true
	}
}

// WithShowMatchesPosition 在命中中附带词位置。
func WithShowMatchesPosition() SearchOption {
	return func(o *meilisearch.SearchRequest) {
		o.ShowMatchesPosition = true
	}
}

// SearchWithPaging 全文检索（/indexes/{uid}/search）：
// 关键词 q + 结构化过滤 + 排序 + 字段投影 + 分页 + 租户强制。
//
// Total 语义随分页模式不同（Meilisearch 官方契约，见 SearchResult）：
// page 分页为精确 totalHits；offset 分页为估算 estimatedTotalHits；
// token 游标以 `id > last_id` keyset 续页（走 offset 模式，估算 Total）。
func (r *Repository[DTO, ENTITY]) SearchWithPaging(ctx context.Context, q string, req *paginationV1.PagingRequest, opts ...SearchOption) (*SearchResult[DTO], error) {
	if req == nil {
		return nil, errors.New("paging request is nil")
	}
	if err := r.guard(); err != nil {
		return nil, err
	}

	qb := query.NewQueryBuilder()
	qb.SetTextSearch(q)

	// apply filters
	filterExpr, err := paginationFilter.ConvertFilterByPagingRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, err
	}
	req.FilteringType = &paginationV1.PagingRequest_FilterExpr{FilterExpr: filterExpr}

	if _, err = r.structuredFilter.BuildSelectors(qb, req.GetFilterExpr()); err != nil {
		return nil, err
	}

	// select fields
	if req.FieldMask != nil && len(req.GetFieldMask().Paths) > 0 {
		if _, err = r.fieldSelector.BuildSelector(qb, req.GetFieldMask().GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("field selector build error: %v", err))
		}
	}

	// sorting（无显式排序时保留相关性 ranking rules 排序）
	if err := r.applySorting(qb, req.GetOrderBy(), req.GetSorting()); err != nil {
		return nil, err
	}

	// 租户行级强制
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	// pagination
	if !req.GetNoPaging() {
		if req.Page != nil && req.PageSize != nil {
			_ = r.pagePaginator.BuildClause(qb, int(req.GetPage()), int(req.GetPageSize()))
		} else if req.Offset != nil && req.Limit != nil {
			_ = r.offsetPaginator.BuildClause(qb, int(req.GetOffset()), int(req.GetLimit()))
		} else if req.Token != nil && req.Offset != nil {
			_ = r.tokenPaginator.BuildClause(qb, req.GetToken(), int(req.GetOffset()))
		}
	} else if paginator.NoPagingMaxLimit > 0 {
		// 受服务端 maxTotalHits 约束（默认 1000），需要调高见 UpdatePaginationMaxTotalHits
		qb.SetLimit(int64(paginator.NoPagingMaxLimit))
	}

	searchReq := qb.BuildSearch()
	for _, opt := range opts {
		if opt != nil {
			opt(searchReq)
		}
	}

	resp, err := r.client.Search(ctx, r.indexUID, searchReq)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("search documents failed: %v", err))
		return nil, err
	}

	result := &SearchResult[DTO]{
		RawHits:           resp.Hits,
		FacetDistribution: decodeFacetDistribution(resp.FacetDistribution),
		FacetStats:        resp.FacetStats,
		Response:          resp,
	}
	if qb.IsPageMode() {
		// page 模式：精确 totalHits
		result.Total = resp.TotalHits
		result.TotalIsExact = true
	} else {
		// offset 模式：估算 estimatedTotalHits
		result.Total = resp.EstimatedTotalHits
	}

	result.Items = make([]*DTO, 0, len(resp.Hits))
	for _, hit := range resp.Hits {
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnHit[ENTITY](ctx, hit); err != nil {
			return nil, err
		}
		ent, err := decodeHit[ENTITY](hit)
		if err != nil {
			return nil, err
		}
		result.Items = append(result.Items, r.mapper.ToDTO(ent))
	}

	return result, nil
}
