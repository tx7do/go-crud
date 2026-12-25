package mongodb

import (
	"context"
	"errors"
	"fmt"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/mongodb/field"
	"github.com/tx7do/go-crud/mongodb/filter"
	paging "github.com/tx7do/go-crud/mongodb/pagination"
	"github.com/tx7do/go-crud/mongodb/query"
	"github.com/tx7do/go-crud/mongodb/sorting"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
	paginationSorting "github.com/tx7do/go-crud/pagination/sorting"
	"github.com/tx7do/go-crud/viewer"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"
	optionsV2 "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Repository MongoDB 版仓库（泛型）
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	offsetPaginator *paging.OffsetPaginator
	pagePaginator   *paging.PagePaginator
	tokenPaginator  *paging.TokenPaginator

	structuredFilter *filter.StructuredFilter

	structuredSorting      *sorting.StructuredSorting
	orderByStringConverter *paginationSorting.OrderByStringConverter

	fieldSelector *field.Selector

	client     *Client
	collection string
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

// ListWithPaging 针对 paginationV1.PagingRequest 的列表查询（兼容 Query/OrQuery/FilterExpr）
func (r *Repository[DTO, ENTITY]) ListWithPaging(ctx context.Context, req *paginationV1.PagingRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("paging request is nil")
	}
	if r.client == nil {
		return nil, 0, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, 0, errors.New("collection is empty")
	}

	qb := query.NewQueryBuilder()

	var err error

	// apply filters
	var filterExpr *paginationV1.FilterExpr
	filterExpr, err = paginationFilter.ConvertFilterByPagingRequest(req)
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
	if len(req.GetOrderBy()) > 0 {
		var sortings []*paginationV1.Sorting
		sortings, err = r.orderByStringConverter.Convert(req.GetOrderBy())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("convert order by string to sorting failed: %s", err.Error()))
			return nil, 0, err
		}
		_ = r.structuredSorting.BuildOrderClause(qb, sortings)
	} else if len(req.GetSorting()) > 0 {
		_ = r.structuredSorting.BuildOrderClause(qb, req.GetSorting())
	}

	// 租户行级强制：注入 tenant_id 谓词（仅对 tenant-scoped 实体生效；
	// 缺身份 fail-closed / 平台放行 / 租户注入）。语义同 entgo EvalQuery。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, 0, err
	}

	// 计数（在应用分页/游标条件之前统计符合过滤条件的总数）
	total, err := r.Count(ctx, qb)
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
		// NoPagingMaxLimit 是服务端策略而非客户端页长，直接对 builder 施加。
		qb.SetLimit(int64(paginator.NoPagingMaxLimit))
	}

	// 执行查询（传递 FindOptions，包含 Projection / Sort / Skip / Limit）
	filterDoc, findOpts, err := qb.BuildFind()
	if err != nil {
		return nil, 0, err
	}
	if filterDoc == nil {
		filterDoc = bsonV2.M{}
	}

	var results []*ENTITY
	if findOpts != nil {
		err = r.client.Find(ctx, r.collection, filterDoc, &results, findOpts)
	} else {
		err = r.client.Find(ctx, r.collection, filterDoc, &results)
	}
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("find failed: %v", err))
		return nil, 0, err
	}

	// 转换为 DTO
	dtos := make([]*DTO, 0, len(results))
	for _, ent := range results {
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, total, nil
}

// ListWithPagination 针对 paginationV1.PaginationRequest 的列表查询
func (r *Repository[DTO, ENTITY]) ListWithPagination(ctx context.Context, req *paginationV1.PaginationRequest) ([]*DTO, int64, error) {
	if req == nil {
		return nil, 0, errors.New("pagination request is nil")
	}
	if r.client == nil {
		return nil, 0, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, 0, errors.New("collection is empty")
	}

	qb := query.NewQueryBuilder()

	var err error

	// apply filters
	var filterExpr *paginationV1.FilterExpr
	filterExpr, err = paginationFilter.ConvertFilterByPaginationRequest(req)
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
	if len(req.GetOrderBy()) > 0 {
		var sortings []*paginationV1.Sorting
		sortings, err = r.orderByStringConverter.Convert(req.GetOrderBy())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("convert order by string to sorting failed: %s", err.Error()))
			return nil, 0, err
		}
		_ = r.structuredSorting.BuildOrderClause(qb, sortings)
	} else if len(req.GetSorting()) > 0 {
		_ = r.structuredSorting.BuildOrderClause(qb, req.GetSorting())
	}

	// 租户行级强制：注入 tenant_id 谓词（仅对 tenant-scoped 实体生效；
	// 缺身份 fail-closed / 平台放行 / 租户注入）。语义同 entgo EvalQuery。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, 0, err
	}

	// 计数（在应用分页/游标条件之前统计符合过滤条件的总数）
	total, err := r.Count(ctx, qb)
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

	// 执行查询（传递 FindOptions，包含 Projection / Sort / Skip / Limit）
	filterDoc, findOpts, err := qb.BuildFind()
	if err != nil {
		return nil, 0, err
	}
	if filterDoc == nil {
		filterDoc = bsonV2.M{}
	}

	var results []*ENTITY
	if findOpts != nil {
		err = r.client.Find(ctx, r.collection, filterDoc, &results, findOpts)
	} else {
		err = r.client.Find(ctx, r.collection, filterDoc, &results)
	}
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("find failed: %v", err))
		return nil, 0, err
	}

	// 转换为 DTO
	dtos := make([]*DTO, 0, len(results))
	for _, ent := range results {
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, total, nil
}

// Get 根据过滤条件返回单条记录（使用 FilterExpr 或 Query/OrQuery 前置构建 qb）
func (r *Repository[DTO, ENTITY]) Get(ctx context.Context, qb *query.Builder, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, errors.New("collection is empty")
	}

	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	// 如果提供了 viewMask，则构建 select 子句（日志记录错误但继续）
	if viewMask != nil && len(viewMask.Paths) > 0 {
		if _, err := r.fieldSelector.BuildSelector(qb, viewMask.GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("build field select selector failed: %s", err.Error()))
		}
	}

	filterDoc, findOneOpts, err := qb.BuildFindOne()
	if err != nil {
		return nil, err
	}
	if filterDoc == nil {
		filterDoc = bsonV2.M{}
	}

	var ent ENTITY
	if findOneOpts != nil {
		err = r.client.FindOne(ctx, r.collection, filterDoc, &ent, findOneOpts)
	} else {
		err = r.client.FindOne(ctx, r.collection, filterDoc, &ent)
	}
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("find one failed: %v", err))
		return nil, err
	}

	dto := r.mapper.ToDTO(&ent)
	return dto, nil
}

// Create 插入一条记录
func (r *Repository[DTO, ENTITY]) Create(ctx context.Context, dto *DTO) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, errors.New("collection is empty")
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	ent := r.mapper.ToEntity(dto)

	// 租户强制：tenant-scoped 实体在租户业务视图下强制覆盖 tenant_id
	// （语义同 entgo EvalMutation Create）。
	if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
		return nil, err
	}

	if _, err := r.client.InsertOne(ctx, r.collection, ent); err != nil {
		log.Error(context.Background(), fmt.Sprintf("insert failed: %v", err))
		return nil, err
	}

	return r.mapper.ToDTO(ent), nil
}

// BatchCreate 批量插入
func (r *Repository[DTO, ENTITY]) BatchCreate(ctx context.Context, dtos []*DTO) ([]*DTO, error) {
	if r.client == nil {
		return nil, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, errors.New("collection is empty")
	}
	if len(dtos) == 0 {
		return nil, nil
	}

	docs := make([]any, 0, len(dtos))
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
		docs = append(docs, e)
	}
	if len(docs) == 0 {
		return nil, nil
	}

	if _, err := r.client.InsertMany(ctx, r.collection, docs); err != nil {
		log.Error(context.Background(), fmt.Sprintf("insert many failed: %v", err))
		return nil, err
	}

	out := make([]*DTO, 0, len(ents))
	for _, e := range ents {
		out = append(out, r.mapper.ToDTO(e))
	}
	return out, nil
}

// Update 根据 filter 在 qb 中定位并更新（qb 应包含 where/selector info）
func (r *Repository[DTO, ENTITY]) Update(ctx context.Context, qb *query.Builder, updateDoc any) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return nil, errors.New("collection is empty")
	}
	if qb == nil {
		return nil, errors.New("query builder is nil for update")
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	filterDoc, _, err := qb.BuildFindOne()
	if err != nil {
		return nil, err
	}
	if filterDoc == nil {
		return nil, errors.New("empty filter for update")
	}

	var ent ENTITY
	err = r.client.FindOneAndUpdate(ctx, r.collection,
		filterDoc, updateDoc,
		&ent,
		optionsV2.FindOneAndUpdate().SetReturnDocument(optionsV2.After),
	)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("update one failed: %v", err))
		return nil, err
	}

	return r.mapper.ToDTO(&ent), nil
}

// Delete 根据 qb 中的 filter 删除（硬删除）
func (r *Repository[DTO, ENTITY]) Delete(ctx context.Context, qb *query.Builder) (int64, error) {
	if r.client == nil {
		return 0, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return 0, errors.New("collection is empty")
	}
	if qb == nil {
		return 0, errors.New("query builder is nil for delete")
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return 0, err
	}

	filterDoc, _, err := qb.BuildFind()
	if err != nil {
		return 0, err
	}
	if filterDoc == nil {
		filterDoc = bsonV2.M{}
	}

	res, err := r.client.DeleteMany(ctx, r.collection, filterDoc)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("delete documents failed: %v", err))
		return 0, err
	}

	return res.DeletedCount, nil
}

// Count 按给定 builder 中的 filter 统计数量
func (r *Repository[DTO, ENTITY]) Count(ctx context.Context, qb *query.Builder) (int64, error) {
	if r.client == nil {
		return 0, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return 0, errors.New("collection is empty")
	}
	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return 0, err
	}

	filterDoc, _, err := qb.BuildFind()
	if err != nil {
		return 0, err
	}

	count, err := r.client.Count(ctx, r.collection, filterDoc)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("count documents failed: %v", err))
		return 0, err
	}

	return count, nil
}

// Exists 判断是否存在符合 qb 的记录
func (r *Repository[DTO, ENTITY]) Exists(ctx context.Context, qb *query.Builder) (bool, error) {
	if r.client == nil {
		return false, errors.New("mongodb database is nil")
	}
	if r.collection == "" {
		return false, errors.New("collection is empty")
	}
	if qb == nil {
		qb = query.NewQueryBuilder()
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return false, err
	}

	filterDoc, _, err := qb.BuildFind()
	if err != nil {
		return false, err
	}

	exist, err := r.client.Exist(ctx, r.collection, filterDoc)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("exist documents failed: %v", err))
		return false, err
	}

	return exist, nil
}
