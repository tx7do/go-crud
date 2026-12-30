package typesense

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/tx7do/go-wind/log"

	api "github.com/typesense/typesense-go/v4/typesense/api"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/typesense/query"
)

// SearchOption 全文检索附加选项（高亮 / Facet / 匹配策略等）。
type SearchOption func(o *api.SearchCollectionParams)

// WithQueryBy 限定全文检索字段（q 非空时服务端必填；逗号分隔多字段，
// 顺序即相关性权重）。
func WithQueryBy(fields ...string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.QueryBy = joinComma(fields)
	}
}

// WithHighlight 高亮命中文本（Highlight 块内生效）。
func WithHighlight(preTag, postTag string, fields ...string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.HighlightStartTag = stringPtrOf(preTag)
		o.HighlightEndTag = stringPtrOf(postTag)
		if len(fields) > 0 {
			o.HighlightFullFields = joinComma(fields)
		}
	}
}

// WithFacets 返回 facet 分布（属性须在 schema 中声明 facet: true）。
func WithFacets(facets ...string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.FacetBy = joinComma(facets)
	}
}

// WithMaxFacetValues 限制每个 facet 返回的值数量（服务端默认 10）。
func WithMaxFacetValues(n int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.MaxFacetValues = intPtrOf(n)
	}
}

// WithNumTypos 设置容错错字数（数值字段默认 0，文本默认 2；0 关闭容错）。
// 注意：生成参数以字符串形态传输（num_typos=1）。
func WithNumTypos(n int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.NumTypos = stringPtrOf(strconv.Itoa(n))
	}
}

// WithPrefix 控制最后一个词的前缀匹配（默认 true）。
// 注意：生成参数以字符串形态传输（prefix=true）。
func WithPrefix(enabled bool) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.Prefix = stringPtrOf(strconv.FormatBool(enabled))
	}
}

// WithDropTokensThreshold 设置丢词阈值（0 关闭丢词，等价全词匹配）。
func WithDropTokensThreshold(n int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.DropTokensThreshold = intPtrOf(n)
	}
}

// WithTypoTokensThreshold 设置错词候选阈值。
func WithTypoTokensThreshold(n int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.TypoTokensThreshold = intPtrOf(n)
	}
}

// WithSplitJoinTokens 设置中缀词拆接模式（optional / fallback / off）。
func WithSplitJoinTokens(mode string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.SplitJoinTokens = stringPtrOf(mode)
	}
}

// WithGroupBy 分组聚合（按字段值分组返回，最多 GroupLimit 组）。
func WithGroupBy(fields []string, limit int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.GroupBy = joinComma(fields)
		o.GroupLimit = intPtrOf(limit)
	}
}

// WithPinnedHits 置顶指定文档（格式 "doc_id:position"）。
func WithPinnedHits(hits ...string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.PinnedHits = joinComma(hits)
	}
}

// WithHiddenHits 隐藏指定文档。
func WithHiddenHits(hits ...string) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.HiddenHits = joinComma(hits)
	}
}

// WithUseCache 启用服务端查询缓存（配合 CacheTtlSeconds）。
func WithUseCache(ttlSeconds int) SearchOption {
	return func(o *api.SearchCollectionParams) {
		o.UseCache = boolPtrOf(true)
		o.CacheTtl = intPtrOf(ttlSeconds)
	}
}

// SearchWithPaging 全文检索（/documents/search）：
// 关键词 q + 可检索字段 + 结构化过滤 + 排序 + 字段投影 + 分页 + 租户强制。
//
// Total 取响应 Found（精确总数）。q 非空时必须提供 query_by
// （WithQueryBy 或 WithQueryByRefs），否则返回 ErrInvalidRequest（fail-closed）。
func (r *Repository[DTO, ENTITY]) SearchWithPaging(ctx context.Context, q string, req *paginationV1.PagingRequest, opts ...SearchOption) (*SearchResult[DTO], error) {
	if req == nil {
		return nil, errors.New("paging request is nil")
	}
	if err := r.guard(); err != nil {
		return nil, err
	}

	qb := query.NewQueryBuilder()
	qb.SetTextSearch(q)
	qb.SetQueryBy(r.queryByRefs...)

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

	// sorting（无显式排序时保留相关性 _text_match 排序）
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
		// 受服务端深度分页 pagination_threshold 约束（默认 50000 行）
		qb.SetLimit(int64(paginator.NoPagingMaxLimit))
	}

	params := qb.BuildSearch()
	for _, opt := range opts {
		if opt != nil {
			opt(params)
		}
	}

	// q 非空必须提供 query_by（服务端会拒绝空 query_by 的全文检索）
	if q != "" && (params.QueryBy == nil || *params.QueryBy == "") {
		return nil, fmt.Errorf("%w: query_by is required for non-empty q (use WithQueryBy)", ErrInvalidRequest)
	}

	res, err := r.client.Search(ctx, r.collection, params)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("search documents failed: %v", err))
		return nil, err
	}

	result := &SearchResult[DTO]{
		FacetDistribution: decodeFacetCounts(res.FacetCounts),
		Response:          res,
	}
	if res.Found != nil {
		result.Total = int64(*res.Found)
	}
	if res.Hits != nil {
		result.RawHits = *res.Hits
	}

	result.Items = make([]*DTO, 0, len(result.RawHits))
	for _, hit := range result.RawHits {
		if hit.Document == nil {
			continue
		}
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnHit[ENTITY](ctx, *hit.Document); err != nil {
			return nil, err
		}
		ent, err := decodeDocument[ENTITY](*hit.Document)
		if err != nil {
			return nil, err
		}
		result.Items = append(result.Items, r.mapper.ToDTO(ent))
	}

	return result, nil
}

// joinComma 以逗号连接字段列表（Typesense 多值查询参数格式）。
func joinComma(fields []string) *string {
	if len(fields) == 0 {
		return nil
	}
	out := ""
	for i, f := range fields {
		if i > 0 {
			out += ","
		}
		out += f
	}
	return &out
}

func stringPtrOf(s string) *string { return &s }

func intPtrOf(i int) *int { return &i }

func boolPtrOf(b bool) *bool { return &b }
