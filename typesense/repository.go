package typesense

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	api "github.com/typesense/typesense-go/v4/typesense/api"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
	paginationSorting "github.com/tx7do/go-crud/pagination/sorting"
	"github.com/tx7do/go-crud/typesense/field"
	"github.com/tx7do/go-crud/typesense/filter"
	paging "github.com/tx7do/go-crud/typesense/pagination"
	"github.com/tx7do/go-crud/typesense/query"
	"github.com/tx7do/go-crud/typesense/sorting"
	"github.com/tx7do/go-crud/viewer"
)

// Repository Typesense 版仓库（泛型）。
//
// 列表/计数/全文检索共用 /documents/search 端点（q 为空即纯过滤浏览，
// Found 为精确总数）；按过滤更新/删除走原生服务端原子操作。
// 实体通过 json 标签映射文档字段（含租户 mixin.TenantID）。
//
// 前提：集合为 schema-first——过滤/排序/facet 字段必须已在 schema 中声明
// （见 schema.go 与 README）。
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	offsetPaginator *paging.OffsetPaginator
	pagePaginator   *paging.PagePaginator
	tokenPaginator  *paging.TokenPaginator

	structuredFilter *filter.StructuredFilter

	structuredSorting      *sorting.StructuredSorting
	orderByStringConverter *paginationSorting.OrderByStringConverter

	fieldSelector *field.Selector

	client      *Client
	collection  string
	queryByRefs []string // 默认 query_by 可检索字段（全文检索用）
}

func NewRepository[DTO any, ENTITY any](client *Client, collection string, mapper *mapper.CopierMapper[DTO, ENTITY], logger log.Logger) *Repository[DTO, ENTITY] {
	if logger != nil {
		log.SetLogger(logger)
	}
	return &Repository[DTO, ENTITY]{
		client:     client,
		collection: collection,

		mapper:            mapper,
		structuredSorting: sorting.NewStructuredSorting(),

		offsetPaginator: paging.NewOffsetPaginator(),
		pagePaginator:   paging.NewPagePaginator(),
		tokenPaginator:  paging.NewTokenPaginator(),

		structuredFilter: filter.NewStructuredFilter(),

		orderByStringConverter: paginationSorting.NewOrderByStringConverter(),

		fieldSelector: field.NewFieldSelector(),
	}
}

// WithStructuredFilter 替换结构化过滤器。
func (r *Repository[DTO, ENTITY]) WithStructuredFilter(sf *filter.StructuredFilter) *Repository[DTO, ENTITY] {
	if sf != nil {
		r.structuredFilter = sf
	}
	return r
}

// WithQueryBy 设置默认可检索字段（全文检索 q 非空时服务端必填）。
func (r *Repository[DTO, ENTITY]) WithQueryBy(fields ...string) *Repository[DTO, ENTITY] {
	r.queryByRefs = append([]string(nil), fields...)
	return r
}

func (r *Repository[DTO, ENTITY]) guard() error {
	if r.client == nil {
		return fmt.Errorf("%w: typesense client is nil", ErrClientNotInitialized)
	}
	if r.collection == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	return nil
}

// ListWithPaging 针对 paginationV1.PagingRequest 的列表查询（兼容 Query/OrQuery/FilterExpr）。
// q 为空纯过滤浏览；Total 为精确值（响应 Found）。
func (r *Repository[DTO, ENTITY]) ListWithPaging(ctx context.Context, req *paginationV1.PagingRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("paging request is nil")
	}

	// apply filters（兼容 Query/OrQuery/FilterExpr）
	filterExpr, err := paginationFilter.ConvertFilterByPagingRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, 0, err
	}
	req.FilteringType = &paginationV1.PagingRequest_FilterExpr{FilterExpr: filterExpr}

	qb, err := r.buildQuery(ctx, req.GetFilterExpr(), req.FieldMask, req.GetOrderBy(), req.GetSorting())
	if err != nil {
		return nil, 0, err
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
		// no_paging 为客户端可设置字段，仍施加行数兜底，防止无界查询构成 DoS。
		// 注意：受服务端深度分页 pagination_threshold 约束（默认 50000 行）。
		qb.SetLimit(int64(paginator.NoPagingMaxLimit))
	}

	return r.execute(ctx, qb.BuildSearch())
}

// ListWithPagination 针对 paginationV1.PaginationRequest 的列表查询。
// Total 为精确值（响应 Found）。
func (r *Repository[DTO, ENTITY]) ListWithPagination(ctx context.Context, req *paginationV1.PaginationRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("pagination request is nil")
	}

	// apply filters（兼容 Query/OrQuery/FilterExpr）
	filterExpr, err := paginationFilter.ConvertFilterByPaginationRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, 0, err
	}
	req.FilteringType = &paginationV1.PaginationRequest_FilterExpr{FilterExpr: filterExpr}

	qb, err := r.buildQuery(ctx, req.GetFilterExpr(), req.FieldMask, req.GetOrderBy(), req.GetSorting())
	if err != nil {
		return nil, 0, err
	}

	// pagination
	switch req.GetPaginationType().(type) {
	case *paginationV1.PaginationRequest_OffsetBased:
		_ = r.offsetPaginator.BuildClause(qb, int(req.GetOffsetBased().GetOffset()), int(req.GetOffsetBased().GetLimit()))
	case *paginationV1.PaginationRequest_PageBased:
		_ = r.pagePaginator.BuildClause(qb, int(req.GetPageBased().GetPage()), int(req.GetPageBased().GetPageSize()))
	case *paginationV1.PaginationRequest_TokenBased:
		_ = r.tokenPaginator.BuildClause(qb, req.GetTokenBased().GetToken(), int(req.GetTokenBased().GetPageSize()))
	default:
		// 未指定分页类型（含 no_paging oneof）：施加行数兜底，防止无界查询 DoS
		if paginator.NoPagingMaxLimit > 0 {
			qb.SetLimit(int64(paginator.NoPagingMaxLimit))
		}
	}

	return r.execute(ctx, qb.BuildSearch())
}

// Get 根据过滤条件返回单条记录（qb 应已包含定位条件）。
// 无命中返回 ErrDocumentNotFound；命中文档租户与 Viewer 不一致同样折叠为 ErrDocumentNotFound。
func (r *Repository[DTO, ENTITY]) Get(ctx context.Context, qb *query.Builder, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	// 如果提供了 viewMask，则构建字段投影（日志记录错误但继续）
	if viewMask != nil && len(viewMask.Paths) > 0 {
		if _, err := r.fieldSelector.BuildSelector(qb, viewMask.GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("build field select selector failed: %s", err.Error()))
		}
	}

	qb.SetLimit(1)

	dtos, _, err := r.execute(ctx, qb.BuildSearch())
	if err != nil {
		return nil, err
	}
	if len(dtos) == 0 {
		return nil, fmt.Errorf("%w: no document matches the query", ErrDocumentNotFound)
	}
	return dtos[0], nil
}

// GetByID 按文档主键直读（GET /documents/{id}；无字段投影参数）。
func (r *Repository[DTO, ENTITY]) GetByID(ctx context.Context, documentID string, _ *fieldmaskpb.FieldMask) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if documentID == "" {
		return nil, fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}

	ent := new(ENTITY)
	if err := r.client.GetDocument(ctx, r.collection, documentID, ent); err != nil {
		return nil, err
	}
	// 按 ID 直读无法服务端过滤租户，此处做等价校验（异租户折叠为未找到）。
	if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
		return nil, foldTenantMismatch(err)
	}

	return r.mapper.ToDTO(ent), nil
}

// Create 新增或整体替换文档（upsert 同步语义；与 meilisearch 模块
// Create 的 add-or-replace 语义一致）。严格「存在即冲突」语义请用
// client.CreateDocument。
func (r *Repository[DTO, ENTITY]) Create(ctx context.Context, dto *DTO) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	ent := r.mapper.ToEntity(dto)

	// 租户强制：tenant-scoped 实体在租户业务视图下强制覆盖 tenant_id
	//（语义同 entgo EvalMutation Create）。
	if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
		return nil, err
	}

	if _, err := r.client.UpsertDocument(ctx, r.collection, ent); err != nil {
		log.Error(context.Background(), fmt.Sprintf("upsert document failed: %v", err))
		return nil, wrapError(err, ErrInsertDocument, ErrIndexNotFound)
	}

	return r.mapper.ToDTO(ent), nil
}

// BatchCreate 批量新增或替换（JSONL 导入，upsert 动作，分批提交）。
func (r *Repository[DTO, ENTITY]) BatchCreate(ctx context.Context, dtos []*DTO) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if len(dtos) == 0 {
		return nil, nil
	}

	ents := make([]*ENTITY, 0, len(dtos))
	for _, d := range dtos {
		if d == nil {
			continue
		}
		e := r.mapper.ToEntity(d)
		// 租户强制：每个实体在租户业务视图下强制覆盖 tenant_id。
		if err := viewer.EnforceOnScopedInstance(ctx, e); err != nil {
			return nil, err
		}
		ents = append(ents, e)
	}
	if len(ents) == 0 {
		return nil, nil
	}

	docs := make([]any, 0, len(ents))
	for _, e := range ents {
		docs = append(docs, e)
	}
	if _, err := r.client.BatchUpsertDocuments(ctx, r.collection, docs, DefaultBatchSize); err != nil {
		log.Error(context.Background(), fmt.Sprintf("batch upsert documents failed: %v", err))
		return nil, wrapError(err, ErrBatchInsertDocument, ErrIndexNotFound)
	}

	out := make([]*DTO, 0, len(ents))
	for _, e := range ents {
		out = append(out, r.mapper.ToDTO(e))
	}
	return out, nil
}

// Update 按过滤条件部分更新所有命中文档（服务端原子执行），返回更新后的文档。
//
// 与 mongodb/meilisearch 模块不同：Typesense 原生支持按过滤更新
// （PATCH /documents?filter_by=...），无命中上限、无中间态。
func (r *Repository[DTO, ENTITY]) Update(ctx context.Context, qb *query.Builder, patch any) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if qb == nil {
		return nil, errors.New("query builder is nil for update")
	}
	if patch == nil {
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	updateFilter := qb.BuildFilter()
	if updateFilter == "" {
		return nil, fmt.Errorf("%w: update requires a non-empty filter", ErrInvalidRequest)
	}

	patchDoc, err := patchToMap(patch)
	if err != nil {
		return nil, err
	}

	updated, err := r.client.UpdateByFilter(ctx, r.collection, updateFilter, patchDoc)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("update documents by filter failed: %v", err))
		return nil, err
	}
	if updated == 0 {
		return nil, fmt.Errorf("%w: no document matches the query", ErrDocumentNotFound)
	}

	// 回读更新后的文档
	fetch := query.NewQueryBuilder()
	fetch.SetFilter(updateFilter)
	fetch.SetLimit(int64(paginator.MaxLimit))
	dtos, _, err := r.execute(ctx, fetch.BuildSearch())
	if err != nil {
		return nil, err
	}
	return dtos, nil
}

// UpdateByID 按主键部分更新单条文档（patch 字段覆盖，其余保持）。
func (r *Repository[DTO, ENTITY]) UpdateByID(ctx context.Context, documentID string, patch any) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if documentID == "" {
		return nil, fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	if patch == nil {
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	}

	patchDoc, err := patchToMap(patch)
	if err != nil {
		return nil, err
	}

	if _, err := r.client.UpdateDocument(ctx, r.collection, documentID, patchDoc); err != nil {
		return nil, err
	}
	return r.GetByID(ctx, documentID, nil)
}

// Delete 按过滤条件删除文档（服务端原子执行），返回删除数量。
// 过滤器为空视为编程错误（fail-closed，禁止全量删除）。
func (r *Repository[DTO, ENTITY]) Delete(ctx context.Context, qb *query.Builder) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}
	if qb == nil {
		return 0, errors.New("query builder is nil for delete")
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return 0, err
	}

	deleteFilter := qb.BuildFilter()
	if deleteFilter == "" {
		return 0, fmt.Errorf("%w: delete requires a non-empty filter", ErrInvalidRequest)
	}

	deleted, err := r.client.DeleteByFilter(ctx, r.collection, deleteFilter)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("delete documents failed: %v", err))
		return 0, err
	}
	return deleted, nil
}

// DeleteByID 按主键删除单条文档。
func (r *Repository[DTO, ENTITY]) DeleteByID(ctx context.Context, documentID string) error {
	if err := r.guard(); err != nil {
		return err
	}
	if documentID == "" {
		return fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	return r.client.DeleteDocument(ctx, r.collection, documentID)
}

// Count 按给定 builder 中的过滤条件统计数量（Found 精确值）。
func (r *Repository[DTO, ENTITY]) Count(ctx context.Context, qb *query.Builder) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}
	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return 0, err
	}

	qb.SetLimit(1)

	_, total, err := r.doSearch(ctx, qb.BuildSearch())
	if err != nil {
		return 0, err
	}
	return total, nil
}

// Exists 判断是否存在符合 qb 条件的文档。
func (r *Repository[DTO, ENTITY]) Exists(ctx context.Context, qb *query.Builder) (bool, error) {
	if err := r.guard(); err != nil {
		return false, err
	}
	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return false, err
	}

	qb.SetLimit(1)

	docs, _, err := r.doSearch(ctx, qb.BuildSearch())
	if err != nil {
		return false, err
	}
	return len(docs) > 0, nil
}

// buildQuery 统一的查询管线：过滤 → 投影 → 排序 → 租户注入。
func (r *Repository[DTO, ENTITY]) buildQuery(ctx context.Context,
	filterExpr *paginationV1.FilterExpr,
	viewMask *fieldmaskpb.FieldMask,
	orderBy string,
	sortings []*paginationV1.Sorting,
) (*query.Builder, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}

	qb := query.NewQueryBuilder()
	// query_by 为 Typesense 所有检索路径的前置条件（含空 q 浏览）
	qb.SetQueryBy(r.queryByRefs...)

	// apply filters（Convert 由调用方完成；此处仅接收 FilterExpr）
	if _, err := r.structuredFilter.BuildSelectors(qb, filterExpr); err != nil {
		return nil, err
	}

	// select fields
	if viewMask != nil && len(viewMask.Paths) > 0 {
		if _, err := r.fieldSelector.BuildSelector(qb, viewMask.GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("field selector build error: %v", err))
		}
	}

	// sorting
	if err := r.applySorting(qb, orderBy, sortings); err != nil {
		return nil, err
	}

	// 租户行级强制：注入 tenant_id 谓词（仅对 tenant-scoped 实体生效；
	// 缺身份 fail-closed / 平台放行 / 租户注入）。语义同 entgo EvalQuery。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	return qb, nil
}

// applySorting 应用排序指令：优先 OrderBy 字符串（AIP/JSON 格式），其次 Sorting 列表。
func (r *Repository[DTO, ENTITY]) applySorting(qb *query.Builder, orderBy string, sortings []*paginationV1.Sorting) error {
	if len(orderBy) > 0 {
		orders, err := r.orderByStringConverter.Convert(orderBy)
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("convert order by string to sorting failed: %s", err.Error()))
			return err
		}
		_ = r.structuredSorting.BuildOrderClause(qb, orders)
	} else if len(sortings) > 0 {
		_ = r.structuredSorting.BuildOrderClause(qb, sortings)
	}
	return nil
}

// doSearch 执行检索并返回原始命中文档与精确 Total。
// Typesense 的 search 端点对空 q 也要求 query_by（且 id 不可作为 query_by
// 字段）：未显式设置时自动注入 WithQueryBy 配置，两者皆无则 fail-closed。
func (r *Repository[DTO, ENTITY]) doSearch(ctx context.Context, params *api.SearchCollectionParams) ([]map[string]any, int64, error) {
	if (params.QueryBy == nil || *params.QueryBy == "") && len(r.queryByRefs) > 0 {
		params.QueryBy = stringPtr(strings.Join(r.queryByRefs, ","))
	}
	if params.QueryBy == nil || *params.QueryBy == "" {
		return nil, 0, fmt.Errorf("%w: query_by is required for all searches (use WithQueryBy)", ErrInvalidRequest)
	}
	res, err := r.client.Search(ctx, r.collection, params)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("search documents failed: %v", err))
		return nil, 0, err
	}

	var docs []map[string]any
	if res.Hits != nil {
		docs = make([]map[string]any, 0, len(*res.Hits))
		for _, hit := range *res.Hits {
			if hit.Document != nil {
				docs = append(docs, *hit.Document)
			}
		}
	}
	var total int64
	if res.Found != nil {
		total = int64(*res.Found)
	}
	return docs, total, nil
}

// execute 执行检索并解码为 DTO 列表（含逐条租户校验）。
func (r *Repository[DTO, ENTITY]) execute(ctx context.Context, params *api.SearchCollectionParams) ([]*DTO, int64, error) {
	docs, total, err := r.doSearch(ctx, params)
	if err != nil {
		return nil, 0, err
	}

	dtos := make([]*DTO, 0, len(docs))
	for _, doc := range docs {
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnHit[ENTITY](ctx, doc); err != nil {
			return nil, 0, err
		}
		ent, err := decodeDocument[ENTITY](doc)
		if err != nil {
			return nil, 0, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, total, nil
}

// decodeDocument 将命中文档解码为实体。
func decodeDocument[ENTITY any](document map[string]any) (*ENTITY, error) {
	raw, err := json.Marshal(document)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	ent := new(ENTITY)
	if err := json.Unmarshal(raw, ent); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	return ent, nil
}

// patchToMap 把 patch 归一为 map[string]any（struct/DTO 经 JSON 序列化中转）。
func patchToMap(patch any) (map[string]any, error) {
	switch t := patch.(type) {
	case nil:
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	case map[string]any:
		return t, nil
	case *map[string]any:
		if t != nil {
			return *t, nil
		}
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	case string:
		var m map[string]any
		if err := json.Unmarshal([]byte(t), &m); err != nil {
			return nil, fmt.Errorf("%w: patch string is not valid JSON: %v", ErrInvalidRequest, err)
		}
		return m, nil
	case []byte:
		var m map[string]any
		if err := json.Unmarshal(t, &m); err != nil {
			return nil, fmt.Errorf("%w: patch bytes is not valid JSON: %v", ErrInvalidRequest, err)
		}
		return m, nil
	default:
		raw, err := json.Marshal(patch)
		if err != nil {
			return nil, fmt.Errorf("%w: patch is not marshalable: %v", ErrInvalidRequest, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("%w: patch must decode to a JSON object: %v", ErrInvalidRequest, err)
		}
		return m, nil
	}
}
