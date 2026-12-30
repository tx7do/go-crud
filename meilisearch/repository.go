package meilisearch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	meilisearch "github.com/meilisearch/meilisearch-go"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/field"
	"github.com/tx7do/go-crud/meilisearch/filter"
	paging "github.com/tx7do/go-crud/meilisearch/pagination"
	"github.com/tx7do/go-crud/meilisearch/query"
	"github.com/tx7do/go-crud/meilisearch/sorting"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
	paginationSorting "github.com/tx7do/go-crud/pagination/sorting"
	"github.com/tx7do/go-crud/viewer"
)

// Repository Meilisearch 版仓库（泛型）。
//
// 列表/计数走文档浏览端点（/indexes/{uid}/documents，Filter/Sort/Fields +
// 精确 Total）；全文检索（q + 高亮 + Facet）见 SearchWithPaging。
// 写入按模块 waitForWrite 配置等待任务终态（默认同步语义）。
//
// 实体通过 json 标签映射文档字段（含租户 mixin.TenantID）。
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	offsetPaginator *paging.OffsetPaginator
	pagePaginator   *paging.PagePaginator
	tokenPaginator  *paging.TokenPaginator

	structuredFilter *filter.StructuredFilter

	structuredSorting      *sorting.StructuredSorting
	orderByStringConverter *paginationSorting.OrderByStringConverter

	fieldSelector *field.Selector

	client   *Client
	indexUID string
}

func NewRepository[DTO any, ENTITY any](client *Client, indexUID string, mapper *mapper.CopierMapper[DTO, ENTITY], logger log.Logger) *Repository[DTO, ENTITY] {
	if logger != nil {
		log.SetLogger(logger)
	}
	return &Repository[DTO, ENTITY]{
		client:   client,
		indexUID: indexUID,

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

// WithStructuredFilter 替换结构化过滤器（如开启实验性 CONTAINS 系算子）。
func (r *Repository[DTO, ENTITY]) WithStructuredFilter(sf *filter.StructuredFilter) *Repository[DTO, ENTITY] {
	if sf != nil {
		r.structuredFilter = sf
	}
	return r
}

func (r *Repository[DTO, ENTITY]) guard() error {
	if r.client == nil {
		return fmt.Errorf("%w: meilisearch client is nil", ErrClientNotInitialized)
	}
	if r.indexUID == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	return nil
}

// ListWithPaging 针对 paginationV1.PagingRequest 的列表查询（兼容 Query/OrQuery/FilterExpr）。
// 走文档浏览端点，Total 为精确值。
func (r *Repository[DTO, ENTITY]) ListWithPaging(ctx context.Context, req *paginationV1.PagingRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("paging request is nil")
	}
	if err := r.guard(); err != nil {
		return nil, 0, err
	}

	qb := query.NewQueryBuilder()

	// apply filters
	filterExpr, err := paginationFilter.ConvertFilterByPagingRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, 0, err
	}
	req.FilteringType = &paginationV1.PagingRequest_FilterExpr{FilterExpr: filterExpr}

	if _, err = r.structuredFilter.BuildSelectors(qb, req.GetFilterExpr()); err != nil {
		return nil, 0, err
	}

	// select fields
	if req.FieldMask != nil && len(req.GetFieldMask().Paths) > 0 {
		if _, err = r.fieldSelector.BuildSelector(qb, req.GetFieldMask().GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("field selector build error: %v", err))
		}
	}

	// sorting
	if err := r.applySorting(qb, req.GetOrderBy(), req.GetSorting()); err != nil {
		return nil, 0, err
	}

	// 租户行级强制：注入 tenant_id 谓词（仅对 tenant-scoped 实体生效；
	// 缺身份 fail-closed / 平台放行 / 租户注入）。语义同 entgo EvalQuery。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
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
		// 注意：受服务端 maxTotalHits 约束（默认 1000），需要调高见 UpdatePaginationMaxTotalHits。
		qb.SetLimit(int64(paginator.NoPagingMaxLimit))
	}

	return r.browse(ctx, qb)
}

// ListWithPagination 针对 paginationV1.PaginationRequest 的列表查询。
// 走文档浏览端点，Total 为精确值。
func (r *Repository[DTO, ENTITY]) ListWithPagination(ctx context.Context, req *paginationV1.PaginationRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("pagination request is nil")
	}
	if err := r.guard(); err != nil {
		return nil, 0, err
	}

	qb := query.NewQueryBuilder()

	// apply filters
	filterExpr, err := paginationFilter.ConvertFilterByPaginationRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, 0, err
	}
	req.FilteringType = &paginationV1.PaginationRequest_FilterExpr{FilterExpr: filterExpr}

	if _, err = r.structuredFilter.BuildSelectors(qb, req.GetFilterExpr()); err != nil {
		return nil, 0, err
	}

	// select fields
	if req.FieldMask != nil && len(req.GetFieldMask().Paths) > 0 {
		if _, err = r.fieldSelector.BuildSelector(qb, req.GetFieldMask().GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("field selector build error: %v", err))
		}
	}

	// sorting
	if err := r.applySorting(qb, req.GetOrderBy(), req.GetSorting()); err != nil {
		return nil, 0, err
	}

	// 租户行级强制
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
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

	return r.browse(ctx, qb)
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

	docs, err := r.fetchDocuments(ctx, qb)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("%w: no document matches the query", ErrDocumentNotFound)
	}

	ent, err := decodeHit[ENTITY](docs[0])
	if err != nil {
		return nil, err
	}
	// 命中文档租户校验（读路径纵深防御；异租户文档折叠为未找到）。
	if err := verifyTenantOnHit[ENTITY](ctx, docs[0]); err != nil {
		return nil, foldTenantMismatch(err)
	}

	return r.mapper.ToDTO(ent), nil
}

// GetByID 按文档主键直读（/indexes/{uid}/documents/{id}）。
func (r *Repository[DTO, ENTITY]) GetByID(ctx context.Context, id string, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: document identifier is empty", ErrInvalidRequest)
	}

	var fields []string
	if viewMask != nil && len(viewMask.Paths) > 0 {
		scratch := query.NewQueryBuilder()
		if _, err := r.fieldSelector.BuildSelector(scratch, viewMask.GetPaths()); err == nil {
			browseQuery, _ := scratch.BuildBrowse()
			fields = browseQuery.Fields
		}
	}

	ent := new(ENTITY)
	if err := r.client.GetDocument(ctx, r.indexUID, id, fields, ent); err != nil {
		return nil, err
	}
	// 按 ID 直读无法服务端过滤租户，此处做等价校验（异租户折叠为未找到）。
	if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
		return nil, foldTenantMismatch(err)
	}

	return r.mapper.ToDTO(ent), nil
}

// Create 插入一条文档（add-or-replace；等待任务终态）。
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

	opts, err := r.documentOptions(ctx)
	if err != nil {
		return nil, err
	}
	info, err := r.client.AddDocuments(ctx, r.indexUID, []*ENTITY{ent}, opts)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("insert document failed: %v", err))
		return nil, wrapError(err, ErrInsertDocument, ErrIndexNotFound)
	}
	if _, err := r.client.waitTask(ctx, info); err != nil {
		return nil, err
	}

	return r.mapper.ToDTO(ent), nil
}

// BatchCreate 批量插入文档（add-or-replace；等待任务终态）。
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

	opts, err := r.documentOptions(ctx)
	if err != nil {
		return nil, err
	}
	info, err := r.client.AddDocuments(ctx, r.indexUID, ents, opts)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("batch insert documents failed: %v", err))
		return nil, wrapError(err, ErrBatchInsertDocument, ErrIndexNotFound)
	}
	if _, err := r.client.waitTask(ctx, info); err != nil {
		return nil, err
	}

	out := make([]*DTO, 0, len(ents))
	for _, e := range ents {
		out = append(out, r.mapper.ToDTO(e))
	}
	return out, nil
}

// Update 按过滤条件部分更新所有命中文档（上限 paginator.MaxLimit 条）。
//
// Meilisearch 无原子的按过滤更新：先浏览命中主键，再按主键批量部分更新
// （add-or-update 语义，patch 字段覆盖原文档字段，其余字段保持）。
// 非原子操作：并发写入下两次提交间存在中间态。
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

	pk, err := r.client.PrimaryKey(ctx, r.indexUID)
	if err != nil {
		return nil, err
	}

	// 限定命中范围，仅取主键字段
	qb.SetLimit(int64(paginator.MaxLimit))
	scratch := query.NewQueryBuilder()
	scratch.SetFilter(qb.BuildFilter())
	scratch.SetSource(pk)
	scratch.SetLimit(int64(paginator.MaxLimit))

	docs, err := r.fetchDocuments(ctx, scratch)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("%w: no document matches the query", ErrDocumentNotFound)
	}

	rawIDs := make([]json.RawMessage, 0, len(docs))
	for _, doc := range docs {
		id, ok := hitIdentifierRaw(doc, pk)
		if !ok {
			continue
		}
		rawIDs = append(rawIDs, id)
	}
	if len(rawIDs) == 0 {
		return nil, fmt.Errorf("%w: no document identifier in matched hits", ErrUpdateDocument)
	}

	if err := r.updateByIdentifiers(ctx, pk, rawIDs, patch); err != nil {
		return nil, err
	}

	// 回读更新后的文档（browse 端点 Ids 过滤以字符串主键比较）
	ids := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		ids = append(ids, rawIdentifierString(raw))
	}
	return r.fetchByIDs(ctx, ids)
}

// UpdateByID 按主键部分更新单条文档（add-or-update；等待任务终态）。
//
// 主键类型按字面量推断：整数字符串按数值主键提交，其余按字符串主键提交
// （字符串主键恰为纯数字的场景请改用 Update 按过滤更新）。
func (r *Repository[DTO, ENTITY]) UpdateByID(ctx context.Context, id string, patch any) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: document identifier is empty", ErrInvalidRequest)
	}
	if patch == nil {
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	}

	pk, err := r.client.PrimaryKey(ctx, r.indexUID)
	if err != nil {
		return nil, err
	}

	if err := r.updateByIdentifiers(ctx, pk, []json.RawMessage{identifierLiteral(id)}, patch); err != nil {
		return nil, err
	}

	dtos, err := r.fetchByIDs(ctx, []string{id})
	if err != nil {
		return nil, err
	}
	if len(dtos) == 0 {
		return nil, fmt.Errorf("%w: document %q not found after update", ErrDocumentNotFound, id)
	}
	return dtos[0], nil
}

// Delete 按过滤条件删除文档（等待任务终态），返回删除数量。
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

	info, err := r.client.DeleteDocumentsByFilter(ctx, r.indexUID, deleteFilter)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("delete documents failed: %v", err))
		return 0, wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	task, err := r.client.waitTask(ctx, info)
	if err != nil {
		return 0, err
	}
	if task == nil {
		// 异步模式：任务未等待，删除数量未知
		return 0, nil
	}
	return task.Details.DeletedDocuments, nil
}

// DeleteByID 按主键删除单条文档（等待任务终态）。
func (r *Repository[DTO, ENTITY]) DeleteByID(ctx context.Context, id string) error {
	if err := r.guard(); err != nil {
		return err
	}
	if id == "" {
		return fmt.Errorf("%w: document identifier is empty", ErrInvalidRequest)
	}
	info, err := r.client.DeleteDocument(ctx, r.indexUID, id)
	if err != nil {
		return wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	_, err = r.client.waitTask(ctx, info)
	return err
}

// Count 按给定 builder 中的过滤条件统计数量（browse 端点精确 Total）。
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

	_, total, err := r.doBrowse(ctx, qb)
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

	docs, err := r.fetchDocuments(ctx, qb)
	if err != nil {
		return false, err
	}
	return len(docs) > 0, nil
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

// browse 执行文档浏览查询并解码为 DTO 列表，返回精确 Total。
func (r *Repository[DTO, ENTITY]) browse(ctx context.Context, qb *query.Builder) ([]*DTO, int64, error) {
	docs, total, err := r.doBrowse(ctx, qb)
	if err != nil {
		return nil, 0, err
	}

	dtos := make([]*DTO, 0, len(docs))
	for _, doc := range docs {
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnHit[ENTITY](ctx, doc); err != nil {
			return nil, 0, err
		}
		ent, err := decodeHit[ENTITY](doc)
		if err != nil {
			return nil, 0, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, total, nil
}

// fetchDocuments 执行文档浏览查询，返回原始命中文档。
func (r *Repository[DTO, ENTITY]) fetchDocuments(ctx context.Context, qb *query.Builder) ([]meilisearch.Hit, error) {
	docs, _, err := r.doBrowse(ctx, qb)
	return docs, err
}

// doBrowse 组装并执行文档浏览查询，返回原始命中文档与精确 Total。
func (r *Repository[DTO, ENTITY]) doBrowse(ctx context.Context, qb *query.Builder) ([]meilisearch.Hit, int64, error) {
	browseReq, _ := qb.BuildBrowse()

	var resp meilisearch.DocumentsResult
	if err := r.client.GetDocuments(ctx, r.indexUID, browseReq, &resp); err != nil {
		log.Error(context.Background(), fmt.Sprintf("browse documents failed: %v", err))
		return nil, 0, err
	}
	return resp.Results, resp.Total, nil
}

// documentOptions 生成写入选项（携带主键，首次写入即确定索引 schema）。
func (r *Repository[DTO, ENTITY]) documentOptions(ctx context.Context) (*meilisearch.DocumentOptions, error) {
	pk, err := r.client.PrimaryKey(ctx, r.indexUID)
	if err != nil {
		return nil, err
	}
	return &meilisearch.DocumentOptions{PrimaryKey: &pk}, nil
}

// updateByIdentifiers 按原始主键值构造部分更新文档并提交（等待任务终态）。
// 主键原值透传（保留数值/字符串类型），仅合并 patch 字段。
func (r *Repository[DTO, ENTITY]) updateByIdentifiers(ctx context.Context, pk string, rawIDs []json.RawMessage, patch any) error {
	patchDoc, err := patchToMap(patch)
	if err != nil {
		return err
	}

	updates := make([]map[string]any, 0, len(rawIDs))
	for _, rawID := range rawIDs {
		doc := make(map[string]any, len(patchDoc)+1)
		doc[pk] = rawID
		for k, v := range patchDoc {
			doc[k] = v
		}
		updates = append(updates, doc)
	}

	opts := &meilisearch.DocumentOptions{PrimaryKey: &pk}
	info, err := r.client.UpdateDocuments(ctx, r.indexUID, updates, opts)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("update documents failed: %v", err))
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	if _, err := r.client.waitTask(ctx, info); err != nil {
		return err
	}
	return nil
}

// fetchByIDs 按主键列表回读文档并解码为 DTO。
func (r *Repository[DTO, ENTITY]) fetchByIDs(ctx context.Context, ids []string) ([]*DTO, error) {
	qb := query.NewQueryBuilder()
	qb.SetLimit(int64(len(ids)))

	browseReq, _ := qb.BuildBrowse()
	browseReq.Ids = ids

	var resp meilisearch.DocumentsResult
	if err := r.client.GetDocuments(ctx, r.indexUID, browseReq, &resp); err != nil {
		return nil, err
	}

	dtos := make([]*DTO, 0, len(resp.Results))
	for _, doc := range resp.Results {
		if err := verifyTenantOnHit[ENTITY](ctx, doc); err != nil {
			return nil, err
		}
		ent, err := decodeHit[ENTITY](doc)
		if err != nil {
			return nil, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, nil
}

// decodeHit 将命中文档解码为实体。
func decodeHit[ENTITY any](hit meilisearch.Hit) (*ENTITY, error) {
	ent := new(ENTITY)
	if err := hit.DecodeInto(ent); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	return ent, nil
}

// hitIdentifierRaw 从命中文档提取主键原始 JSON（保留数值/字符串类型）。
func hitIdentifierRaw(hit meilisearch.Hit, pk string) (json.RawMessage, bool) {
	raw, ok := hit[pk]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return nil, false
	}
	return json.RawMessage(raw), true
}

// rawIdentifierString 主键原始 JSON 的字符串形态（回读 Ids 过滤用）。
func rawIdentifierString(raw json.RawMessage) string {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return string(raw)
	}
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	default:
		return string(raw)
	}
}

// identifierLiteral 调用方字符串主键的字面量形态：整数按数值主键，其余按字符串主键。
func identifierLiteral(id string) json.RawMessage {
	if n, err := strconv.ParseInt(id, 10, 64); err == nil {
		return json.RawMessage(strconv.FormatInt(n, 10))
	}
	raw, _ := json.Marshal(id)
	return raw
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
