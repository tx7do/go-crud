package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/clickhouse/field"
	"github.com/tx7do/go-crud/clickhouse/filter"
	paging "github.com/tx7do/go-crud/clickhouse/pagination"
	"github.com/tx7do/go-crud/clickhouse/query"
	"github.com/tx7do/go-crud/clickhouse/sorting"
	paginationFilter "github.com/tx7do/go-crud/pagination/filter"
	"github.com/tx7do/go-crud/pagination/paginator"
	paginationSorting "github.com/tx7do/go-crud/pagination/sorting"
	"github.com/tx7do/go-crud/viewer"
)

// PagingResult 是通用的分页返回结构，包含 items 和 total 字段
type PagingResult[E any] struct {
	Items []*E  `json:"items"`
	Total int64 `json:"total"`
}

// Repository GORM 仓库，包含常用的 CRUD 方法
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	offsetPaginator *paging.OffsetPaginator
	pagePaginator   *paging.PagePaginator
	tokenPaginator  *paging.TokenPaginator

	structuredFilter *filter.StructuredFilter

	structuredSorting      *sorting.StructuredSorting
	orderByStringConverter *paginationSorting.OrderByStringConverter

	fieldSelector *field.Selector

	client *Client
	table  string
}

func NewRepository[DTO any, ENTITY any](client *Client, mapper *mapper.CopierMapper[DTO, ENTITY], table string, logger log.Logger) *Repository[DTO, ENTITY] {
	if logger != nil {
		log.SetLogger(logger)
	}
	return &Repository[DTO, ENTITY]{
		client: client,
		mapper: mapper,

		table:           table,
		offsetPaginator: paging.NewOffsetPaginator(),
		pagePaginator:   paging.NewPagePaginator(),
		tokenPaginator:  paging.NewTokenPaginator(),

		structuredFilter: filter.NewStructuredFilter(),

		structuredSorting:      sorting.NewStructuredSorting(),
		orderByStringConverter: paginationSorting.NewOrderByStringConverter(),

		fieldSelector: field.NewFieldSelector(),
	}
}

// Count 使用 ClickHouse client 计算符合 baseWhere 的记录数
// baseWhere: 可以包含 "WHERE ..." 前缀或只写条件表达式（函数会自动拼接）
// 示例调用： total, err := q.Count(ctx, "id = ?", id)
// 支持当只传入一个切片参数时自动展开： q.Count(ctx, "id IN (?)", []int{1,2,3})
// expandINPlaceholders 将 where 子句中的 "IN (?)" 占位符展开为与切片参数个数
// 一致的占位符个数；空切片展开为 IN (NULL)（恒不匹配）。
func expandINPlaceholders(where string, n int) string {
	switch {
	case n > 1:
		placeholders := strings.TrimRight(strings.Repeat("?,", n), ",")
		return strings.ReplaceAll(where, "IN (?)", "IN ("+placeholders+")")
	case n == 0:
		return strings.ReplaceAll(where, "IN (?)", "IN (NULL)")
	default:
		return where
	}
}

func (r *Repository[DTO, ENTITY]) Count(ctx context.Context, baseWhere string, whereArgs ...any) (int64, error) {
	return r.countInternal(ctx, baseWhere, true, whereArgs...)
}

func (r *Repository[DTO, ENTITY]) countInternal(ctx context.Context, baseWhere string, injectTenant bool, whereArgs ...any) (int64, error) {
	if r.client == nil {
		return 0, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return 0, errors.New("table is empty")
	}

	// 展开单个切片参数为独立参数，并同步展开 IN (?) 占位符
	if len(whereArgs) == 1 {
		v := reflect.ValueOf(whereArgs[0])
		if v.IsValid() && v.Kind() == reflect.Slice {
			expanded := make([]any, v.Len())
			for i := 0; i < v.Len(); i++ {
				expanded[i] = v.Index(i).Interface()
			}
			baseWhere = expandINPlaceholders(baseWhere, len(expanded))
			whereArgs = expanded
		}
	}

	// 租户行级强制：tenant-scoped 实体追加 tenant_id 谓词（避免 ListWithPaging 重复注入）。
	if injectTenant {
		var err2 error
		baseWhere, whereArgs, err2 = InjectTenantFilterIntoBaseWhere[ENTITY](ctx, baseWhere, whereArgs)
		if err2 != nil {
			return 0, err2
		}
	}

	aSql := "SELECT COUNT(1) FROM " + r.table
	bw := strings.TrimSpace(baseWhere)
	if bw != "" {
		// 如果用户传入的不包含 WHERE 前缀，自动添加
		if !strings.HasPrefix(strings.ToUpper(bw), "WHERE") {
			aSql += " WHERE " + bw
		} else {
			aSql += " " + bw
		}
	}

	// 使用底层连接执行查询
	rows, err := r.client.conn.Query(ctx, aSql, whereArgs...)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("clickhouse count query failed: %v", err))
		return 0, errors.New("count query failed")
	}
	defer func() {
		if cerr := rows.Close(); cerr != nil {
			log.Error(context.Background(), fmt.Sprintf("failed to close rows: %v", cerr))
		}
	}()

	var cnt uint64
	if rows.Next() {
		if scanErr := rows.Scan(&cnt); scanErr != nil {
			log.Error(context.Background(), fmt.Sprintf("scan count failed: %v", scanErr))
			return 0, errors.New("scan count failed")
		}
		return int64(cnt), nil
	}

	if iterErr := rows.Err(); iterErr != nil {
		log.Error(context.Background(), fmt.Sprintf("rows iteration error: %v", iterErr))
		return 0, errors.New("rows iteration error")
	}

	// 没有行时返回 0
	return 0, nil
}

// ListWithPaging 使用 PagingRequest 查询列表
func (r *Repository[DTO, ENTITY]) ListWithPaging(ctx context.Context, req *paginationV1.PagingRequest) (*PagingResult[DTO], error) {
	if req == nil {
		return nil, errors.New("paging request is nil")
	}
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}

	queryBuilder := query.NewQueryBuilder(r.table, log.GetLogger())

	var err error

	// filters
	var filterExpr *paginationV1.FilterExpr
	filterExpr, err = paginationFilter.ConvertFilterByPagingRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, err
	}
	req.FilteringType = &paginationV1.PagingRequest_FilterExpr{FilterExpr: filterExpr}

	_, err = r.structuredFilter.BuildSelectors(queryBuilder, req.GetFilterExpr())
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("build structured filter selectors failed: %s", err.Error()))
		return nil, err
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, queryBuilder); err != nil {
		return nil, err
	}

	// 计数（tenant_id 已注入 queryBuilder，跳过二次注入）
	aSql, args := queryBuilder.BuildWhereParam()
	total, err := r.countInternal(ctx, aSql, false, args...)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("count query failed: %v", err))
		return nil, err
	}

	// select fields
	if req.FieldMask != nil && len(req.GetFieldMask().Paths) > 0 {
		_, err = r.fieldSelector.BuildSelector(queryBuilder, req.GetFieldMask().GetPaths())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("build field select selector failed: %s", err.Error()))
		}
	}

	// order by
	if len(req.GetSorting()) > 0 {
		_ = r.structuredSorting.BuildOrderClause(queryBuilder, req.GetSorting())
	} else if len(req.GetOrderBy()) > 0 {
		var sortings []*paginationV1.Sorting
		sortings, err = r.orderByStringConverter.Convert(req.GetOrderBy())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("convert order by string to sorting failed: %s", err.Error()))
			return nil, err
		}
		_ = r.structuredSorting.BuildOrderClause(queryBuilder, sortings)
	}

	// pagination
	if !req.GetNoPaging() {
		if req.Page != nil && req.PageSize != nil {
			_ = r.pagePaginator.BuildClause(queryBuilder, int(req.GetPage()), int(req.GetPageSize()))
		} else if req.Offset != nil && req.Limit != nil {
			_ = r.offsetPaginator.BuildClause(queryBuilder, int(req.GetOffset()), int(req.GetLimit()))
		} else if req.Token != nil && req.Offset != nil {
			_ = r.tokenPaginator.BuildClause(queryBuilder, req.GetToken(), int(req.GetOffset()))
		}
	} else if paginator.NoPagingMaxLimit > 0 {
		// no_paging 为客户端可设置字段，仍施加行数兜底，防止无界查询构成 DoS。
		// NoPagingMaxLimit 是服务端策略而非客户端页长，直接对 builder 施加，
		// 不经 WithLimit（会被面向客户端的 paginator.MaxLimit 截断到 100）。
		queryBuilder.Limit(paginator.NoPagingMaxLimit)
	}

	// 使用 client.Query（creator + results slice）
	var rawResults []any
	creator := func() any {
		var e ENTITY
		return &e
	}
	aSql, args = queryBuilder.Build()
	if err = r.client.Query(ctx, creator, &rawResults, aSql, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("list query failed: %v", err))
		return nil, errors.New("list query failed")
	}

	// 转换为 DTOs
	dtos := make([]*DTO, 0, len(rawResults))
	for _, res := range rawResults {
		if ptr, ok := res.(*ENTITY); ok {
			dtos = append(dtos, r.mapper.ToDTO(ptr))
		}
	}

	res := &PagingResult[DTO]{
		Items: dtos,
		Total: total,
	}
	return res, nil
}

// ListWithPagination 使用 PaginationRequest 查询列表
func (r *Repository[DTO, ENTITY]) ListWithPagination(ctx context.Context, req *paginationV1.PaginationRequest) (*PagingResult[DTO], error) {
	if req == nil {
		return nil, errors.New("pagination request is nil")
	}
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}

	queryBuilder := query.NewQueryBuilder(r.table, log.GetLogger())

	var err error

	// filters
	var filterExpr *paginationV1.FilterExpr
	filterExpr, err = paginationFilter.ConvertFilterByPaginationRequest(req)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("convert filter string to filter expr failed: %s", err.Error()))
		return nil, err
	}
	req.FilteringType = &paginationV1.PaginationRequest_FilterExpr{FilterExpr: filterExpr}

	_, err = r.structuredFilter.BuildSelectors(queryBuilder, req.GetFilterExpr())
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("build structured filter selectors failed: %s", err.Error()))
		return nil, err
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, queryBuilder); err != nil {
		return nil, err
	}

	// 计数（tenant_id 已注入 queryBuilder，跳过二次注入）
	aSql, args := queryBuilder.BuildWhereParam()
	total, err := r.countInternal(ctx, aSql, false, args...)
	if err != nil {
		log.Error(context.Background(), fmt.Sprintf("count query failed: %v", err))
		return nil, err
	}

	// select fields
	if req.FieldMask != nil && len(req.GetFieldMask().Paths) > 0 {
		_, err = r.fieldSelector.BuildSelector(queryBuilder, req.GetFieldMask().GetPaths())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("build field select selector failed: %s", err.Error()))
		}
	}

	// order by
	if len(req.GetSorting()) > 0 {
		_ = r.structuredSorting.BuildOrderClause(queryBuilder, req.GetSorting())
	} else if len(req.GetOrderBy()) > 0 {
		var sortings []*paginationV1.Sorting
		sortings, err = r.orderByStringConverter.Convert(req.GetOrderBy())
		if err != nil {
			log.Error(context.Background(), fmt.Sprintf("convert order by string to sorting failed: %s", err.Error()))
			return nil, err
		}
		_ = r.structuredSorting.BuildOrderClause(queryBuilder, sortings)
	}

	// pagination
	switch req.GetPaginationType().(type) {
	case *paginationV1.PaginationRequest_OffsetBased:
		_ = r.offsetPaginator.BuildClause(queryBuilder, int(req.GetOffsetBased().GetOffset()), int(req.GetOffsetBased().GetLimit()))
	case *paginationV1.PaginationRequest_PageBased:
		_ = r.pagePaginator.BuildClause(queryBuilder, int(req.GetPageBased().GetPage()), int(req.GetPageBased().GetPageSize()))
	case *paginationV1.PaginationRequest_TokenBased:
		_ = r.tokenPaginator.BuildClause(queryBuilder, req.GetTokenBased().GetToken(), int(req.GetTokenBased().GetPageSize()))
	default:
		// 未指定分页类型（含 no_paging oneof）：施加行数兜底，防止无界查询 DoS
		if paginator.NoPagingMaxLimit > 0 {
			queryBuilder.Limit(paginator.NoPagingMaxLimit)
		}
	}

	// 使用 client.Query（creator + results slice）
	var rawResults []any
	creator := func() any {
		var e ENTITY
		return &e
	}
	aSql, args = queryBuilder.Build()
	if err = r.client.Query(ctx, creator, &rawResults, aSql, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("list query failed: %v", err))
		return nil, errors.New("list query failed")
	}

	// 转换为 DTOs
	dtos := make([]*DTO, 0, len(rawResults))
	for _, res := range rawResults {
		if ptr, ok := res.(*ENTITY); ok {
			dtos = append(dtos, r.mapper.ToDTO(ptr))
		}
	}

	res := &PagingResult[DTO]{
		Items: dtos,
		Total: total,
	}
	return res, nil
}

// Get 根据查询条件获取单条记录
func (r *Repository[DTO, ENTITY]) Get(ctx context.Context, qb *query.Builder, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}

	// 规范 viewMask 路径
	field.NormalizeFieldMaskPaths(viewMask)

	// 构建查询
	if qb == nil {
		qb = query.NewQueryBuilder(r.table, log.GetLogger())
	} else {
		qb.WithTableName(r.table).WithLogger(log.GetLogger())
	}

	// 如果提供了 viewMask，则构建 select 子句（日志记录错误但继续）
	if viewMask != nil && len(viewMask.Paths) > 0 {
		if _, err := r.fieldSelector.BuildSelector(qb, viewMask.GetPaths()); err != nil {
			log.Error(context.Background(), fmt.Sprintf("build field select selector failed: %s", err.Error()))
		}
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体）。
	if err := InjectTenantFilterIntoBuilder[ENTITY](ctx, qb); err != nil {
		return nil, err
	}

	// 获取 SQL 与参数，并确保只取一条记录
	sqlStr, args := qb.Build()
	sqlStr = strings.TrimSpace(sqlStr)
	// 词边界匹配 LIMIT 关键字，避免列名含子串（如 rate_limit）误判
	// 而跳过 LIMIT 1（导致返回多行）。
	if !query.LimitKeywordPattern.MatchString(sqlStr) {
		sqlStr = sqlStr + " LIMIT 1"
	}

	// 执行查询并读取首条结果
	var rawResults []any
	creator := func() any {
		var e ENTITY
		return &e
	}
	if err := r.client.Query(ctx, creator, &rawResults, sqlStr, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("get query failed: %v", err))
		return nil, errors.New("get query failed")
	}

	if len(rawResults) == 0 {
		return nil, nil
	}

	if ptr, ok := rawResults[0].(*ENTITY); ok {
		return r.mapper.ToDTO(ptr), nil
	}

	log.Error(context.Background(), fmt.Sprintf("unexpected result type"))
	return nil, errors.New("unexpected result type")
}

// Only alias
func (r *Repository[DTO, ENTITY]) Only(ctx context.Context, qb *query.Builder, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	return r.Get(ctx, qb, viewMask)
}

// Create 在数据库中创建一条记录，返回创建后的 DTO
func (r *Repository[DTO, ENTITY]) Create(ctx context.Context, dto *DTO, viewMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	// 规范 viewMask 路径
	field.NormalizeFieldMaskPaths(viewMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 租户强制：tenant-scoped 实体在租户业务视图下强制覆盖 tenant_id。
	if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
		return nil, err
	}

	// 通过反射收集列名与值（优先使用 struct tag: db -> ch -> json，否则使用小写字段名）
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return nil, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	mask := field.MaskSet(viewMask)

	cols := make([]string, 0)
	vals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		// skip unexported
		if sf.PkgPath != "" {
			continue
		}
		// determine column name
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		// apply viewMask if present (支持按字段名或列名匹配)
		if viewMask != nil && len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		}

		cols = append(cols, col)
		vals = append(vals, v.Field(i).Interface())
	}

	if len(cols) == 0 {
		return nil, errors.New("no columns to insert")
	}

	placeholders := strings.Repeat("?,", len(cols))
	placeholders = strings.TrimRight(placeholders, ",")
	aSql := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.table, strings.Join(cols, ","), placeholders)

	if err := r.client.conn.Exec(ctx, aSql, vals...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("create failed: %v", err))
		return nil, errors.New("create failed")
	}

	// 返回创建后的 DTO（ClickHouse 不一定会回填自增字段，视表结构而定）
	return r.mapper.ToDTO(ent), nil
}

// CreateX 使用传入的 db 创建记录，支持 viewMask 指定插入字段，返回受影响行数
func (r *Repository[DTO, ENTITY]) CreateX(ctx context.Context, dto *DTO, viewMask *fieldmaskpb.FieldMask) (int64, error) {
	if r.client == nil {
		return 0, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return 0, errors.New("table is empty")
	}
	if dto == nil {
		return 0, errors.New("dto is nil")
	}

	// 规范 viewMask 路径
	field.NormalizeFieldMaskPaths(viewMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 租户强制：tenant-scoped 实体在租户业务视图下强制覆盖 tenant_id。
	if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
		return 0, err
	}

	// 通过反射收集列名与值（优先使用 struct tag: db -> ch -> json，否则使用小写字段名）
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return 0, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	mask := field.MaskSet(viewMask)

	cols := make([]string, 0)
	vals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		// skip unexported
		if sf.PkgPath != "" {
			continue
		}
		// determine column name
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		// apply viewMask if present (支持按字段名或列名匹配)
		if viewMask != nil && len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		}

		cols = append(cols, col)
		vals = append(vals, v.Field(i).Interface())
	}

	if len(cols) == 0 {
		return 0, errors.New("no columns to insert")
	}

	placeholders := strings.Repeat("?,", len(cols))
	placeholders = strings.TrimRight(placeholders, ",")
	aSql := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.table, strings.Join(cols, ","), placeholders)

	// 执行插入（底层 Exec 通常只返回 error）
	if err := r.client.conn.Exec(ctx, aSql, vals...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("create failed: %v", err))
		return 0, errors.New("create failed")
	}

	// ClickHouse Exec 通常不提供 RowsAffected，成功则返回 1（表示已插入一条）
	return 1, nil
}

// BatchCreate 批量创建记录，返回创建后的 DTO 列表
func (r *Repository[DTO, ENTITY]) BatchCreate(ctx context.Context, dtos []*DTO, viewMask *fieldmaskpb.FieldMask) ([]*DTO, error) {
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}
	if len(dtos) == 0 {
		return nil, nil
	}

	// 规范 viewMask 路径
	field.NormalizeFieldMaskPaths(viewMask)

	// 将 DTO 映射为实体切片（保留具体类型 ENTITY）
	ents := make([]*ENTITY, 0, len(dtos))
	for _, dto := range dtos {
		if dto == nil {
			continue
		}
		ent := r.mapper.ToEntity(dto)
		// 租户强制：每个实体在租户业务视图下强制覆盖 tenant_id。
		if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
			return nil, err
		}
		ents = append(ents, ent)
	}
	if len(ents) == 0 {
		return nil, nil
	}

	// 使用第一个实体的类型和字段信息构建列列表（与单条 Create 保持一致的规则）
	var cols []string
	var fieldIdxs []int
	firstVal := reflect.ValueOf(ents[0])
	if firstVal.Kind() == reflect.Ptr {
		firstVal = firstVal.Elem()
	}
	if !firstVal.IsValid() || firstVal.Kind() != reflect.Struct {
		return nil, errors.New("entity must be a struct or pointer to struct")
	}
	t := firstVal.Type()

	mask := field.MaskSet(viewMask)

	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		// skip unexported
		if sf.PkgPath != "" {
			continue
		}
		// determine column name
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		// apply viewMask if present (支持按字段名或列名匹配)
		if viewMask != nil && len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		}

		cols = append(cols, col)
		fieldIdxs = append(fieldIdxs, i)
	}

	if len(cols) == 0 {
		return nil, errors.New("no columns to insert")
	}

	// 为每条实体收集值，保证顺序与 cols 对应
	vals := make([]any, 0, len(ents)*len(cols))
	for _, ent := range ents {
		v := reflect.ValueOf(ent)
		if v.Kind() == reflect.Ptr {
			v = v.Elem()
		}
		for _, idx := range fieldIdxs {
			vals = append(vals, v.Field(idx).Interface())
		}
	}

	// 构造批量 INSERT 占位符
	rowPlaceholders := "(" + strings.TrimRight(strings.Repeat("?,", len(cols)), ",") + ")"
	rows := make([]string, 0, len(ents))
	for i := 0; i < len(ents); i++ {
		rows = append(rows, rowPlaceholders)
	}
	placeholders := strings.Join(rows, ",")
	aSql := "INSERT INTO " + r.table + " (" + strings.Join(cols, ",") + ") VALUES " + placeholders

	// 执行插入
	if err := r.client.conn.Exec(ctx, aSql, vals...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("batch create failed: %v", err))
		return nil, errors.New("batch create failed")
	}

	// 将实体映射回 DTO 列表并返回
	res := make([]*DTO, 0, len(ents))
	for _, ent := range ents {
		// 保证传入的是 *ENTITY
		e := ent
		res = append(res, r.mapper.ToDTO(e))
	}
	return res, nil
}

// Update 使用传入的 db（可包含 Where）更新记录，支持 updateMask 指定更新字段
func (r *Repository[DTO, ENTITY]) Update(ctx context.Context, dto *DTO, updateMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	// 规范 updateMask 路径
	field.NormalizeFieldMaskPaths(updateMask)
	mask := field.MaskSet(updateMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 反射处理实体字段
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return nil, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	// 识别主键字段（优先： tag `pk:"true"`，其次列名或字段名为 id/ID/Id）
	pkIdx := -1
	var pkCol string
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		// detect pk tag
		if sf.Tag.Get("pk") == "true" {
			pkIdx = i
		}
		// determine column name
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		// detect id-like column if pk not set
		if pkIdx == -1 {
			lc := strings.ToLower(col)
			if lc == "id" || strings.ToLower(sf.Name) == "id" {
				pkIdx = i
			}
		}
		// record pk column if this index chosen
		if pkIdx == i {
			pkCol = col
		}
	}

	if pkIdx == -1 || pkCol == "" {
		return nil, errors.New("primary key field not found; cannot determine WHERE clause")
	}

	// 构建更新列和值，排除主键
	setExprs := make([]string, 0)
	setVals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		if i == pkIdx {
			continue
		}
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		// determine column name
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		// 如果提供了 updateMask，则只更新被包含的字段（支持按字段名或列名）
		if len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		} else {
			// 未提供 updateMask 时，跳过零值字段（避免覆盖为零值）
			if v.Field(i).IsZero() {
				continue
			}
		}

		setExprs = append(setExprs, fmt.Sprintf("%s = ?", col))
		setVals = append(setVals, v.Field(i).Interface())
	}

	if len(setExprs) == 0 {
		return nil, errors.New("no columns to update")
	}

	// 主键值
	pkVal := v.Field(pkIdx).Interface()

	// 构造 ALTER TABLE ... UPDATE ... WHERE ... （ClickHouse mutation）
	whereClause := fmt.Sprintf("%s = ?", pkCol)

	// 租户行级强制：tenant-scoped 实体追加 tenant_id 谓词到 UPDATE 的 WHERE，
	// 防止跨租户更新（语义同 entgo EvalMutation + R-1 注入）。
	var tenantArg any
	if viewer.IsTenantScopedType[ENTITY]() {
		dec, err := viewer.EnforceTenant(ctx)
		if err != nil {
			return nil, err
		}
		if dec.Enforce {
			whereClause += " AND tenant_id = ?"
			tenantArg = dec.TenantID
		}
	}

	// 构造 ALTER TABLE ... UPDATE ... WHERE ...
	aSql := fmt.Sprintf("ALTER TABLE %s UPDATE %s WHERE %s", r.table, strings.Join(setExprs, ", "), whereClause)

	// 执行更新
	var args []any
	args = append(args, setVals...)
	args = append(args, pkVal)
	if tenantArg != nil {
		args = append(args, tenantArg)
	}
	if err := r.client.conn.Exec(ctx, aSql, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("update failed: %v", err))
		return nil, errors.New("update failed")
	}

	// 尝试读取更新后的记录并返回（注意：ClickHouse mutation 可能是异步的）
	var rawResults []any
	creator := func() any {
		var e ENTITY
		return &e
	}
	selectSQL := fmt.Sprintf("SELECT * FROM %s WHERE %s LIMIT 1", r.table, whereClause)
	var readArgs []any
	readArgs = append(readArgs, pkVal)
	if tenantArg != nil {
		readArgs = append(readArgs, tenantArg)
	}
	if err := r.client.Query(ctx, creator, &rawResults, selectSQL, readArgs...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("read updated record failed: %v", err))
		return nil, errors.New("read updated record failed")
	}
	if len(rawResults) == 0 {
		return nil, nil
	}
	if ptr, ok := rawResults[0].(*ENTITY); ok {
		return r.mapper.ToDTO(ptr), nil
	}
	log.Error(context.Background(), fmt.Sprintf("unexpected result type after update"))
	return nil, errors.New("unexpected result type")
}

// UpdateX 使用传入的 db（可包含 Where）更新记录，支持 updateMask 指定更新字段，返回受影响行数
func (r *Repository[DTO, ENTITY]) UpdateX(ctx context.Context, dto *DTO, updateMask *fieldmaskpb.FieldMask) (int64, error) {
	if r.client == nil {
		return 0, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return 0, errors.New("table is empty")
	}
	if dto == nil {
		return 0, errors.New("dto is nil")
	}

	// 规范 updateMask 路径
	field.NormalizeFieldMaskPaths(updateMask)
	mask := field.MaskSet(updateMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 反射处理实体字段
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return 0, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	// 识别主键字段（优先： tag `pk:"true"`，其次列名或字段名为 id/ID/Id）
	pkIdx := -1
	var pkCol string
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		if sf.Tag.Get("pk") == "true" {
			pkIdx = i
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		if pkIdx == -1 {
			lc := strings.ToLower(col)
			if lc == "id" || strings.ToLower(sf.Name) == "id" {
				pkIdx = i
			}
		}
		if pkIdx == i {
			pkCol = col
		}
	}

	if pkIdx == -1 || pkCol == "" {
		return 0, errors.New("primary key field not found; cannot determine WHERE clause")
	}

	// 构建更新列和值，排除主键
	setExprs := make([]string, 0)
	setVals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		if i == pkIdx {
			continue
		}
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		// 如果提供了 updateMask，则只更新被包含的字段（支持按字段名或列名）
		if len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		} else {
			// 未提供 updateMask 时，跳过零值字段（避免覆盖为零值）
			if v.Field(i).IsZero() {
				continue
			}
		}

		setExprs = append(setExprs, fmt.Sprintf("%s = ?", col))
		setVals = append(setVals, v.Field(i).Interface())
	}

	if len(setExprs) == 0 {
		return 0, errors.New("no columns to update")
	}

	// 主键值
	pkVal := v.Field(pkIdx).Interface()

	// 构造 ALTER TABLE ... UPDATE ... WHERE ... （ClickHouse mutation）
	whereClause := fmt.Sprintf("%s = ?", pkCol)
	aSql := fmt.Sprintf("ALTER TABLE %s UPDATE %s WHERE %s", r.table, strings.Join(setExprs, ", "), whereClause)

	// 执行更新
	args := append(setVals, pkVal)
	if err := r.client.conn.Exec(ctx, aSql, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("update failed: %v", err))
		return 0, errors.New("update failed")
	}

	// ClickHouse Exec 通常不提供 RowsAffected，成功则返回 1（表示已提交 mutation）
	return 1, nil
}

// Upsert 使用传入的 db（可包含 Where/其他 scope）执行插入或冲突更新，支持 updateMask 指定冲突时更新的字段
func (r *Repository[DTO, ENTITY]) Upsert(ctx context.Context, dto *DTO, updateMask *fieldmaskpb.FieldMask) (*DTO, error) {
	if r.client == nil {
		return nil, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return nil, errors.New("table is empty")
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	// 规范 updateMask 路径
	field.NormalizeFieldMaskPaths(updateMask)
	mask := field.MaskSet(updateMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 反射实体，识别主键并构建列/值用于 INSERT
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return nil, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	// 识别主键索引与列名（同 Update 的规则）
	pkIdx := -1
	var pkCol string
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		if sf.Tag.Get("pk") == "true" {
			pkIdx = i
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		if pkIdx == -1 {
			lc := strings.ToLower(col)
			if lc == "id" || strings.ToLower(sf.Name) == "id" {
				pkIdx = i
			}
		}
		if pkIdx == i {
			pkCol = col
		}
	}

	// 构建 INSERT 列与值（仍包含主键字段）
	cols := make([]string, 0)
	vals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		cols = append(cols, col)
		vals = append(vals, v.Field(i).Interface())
	}

	if len(cols) == 0 {
		return nil, errors.New("no columns to insert")
	}

	placeholders := strings.Repeat("?,", len(cols))
	placeholders = strings.TrimRight(placeholders, ",")
	insertSQL := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.table, strings.Join(cols, ","), placeholders)

	// 先尝试 INSERT
	if err := r.client.conn.Exec(ctx, insertSQL, vals...); err == nil {
		// 插入成功，返回 DTO
		e := ent
		return r.mapper.ToDTO(e), nil
	}

	// 插入失败：尝试按主键 UPDATE
	if pkIdx == -1 || pkCol == "" {
		log.Error(context.Background(), fmt.Sprintf("upsert insert failed and primary key not found"))
		return nil, errors.New("upsert failed and primary key not found")
	}

	// 构建 UPDATE 的 set 列与值（排除主键）
	setExprs := make([]string, 0)
	setVals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		if i == pkIdx {
			continue
		}
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		if len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		} else {
			if v.Field(i).IsZero() {
				continue
			}
		}

		setExprs = append(setExprs, fmt.Sprintf("%s = ?", col))
		setVals = append(setVals, v.Field(i).Interface())
	}

	if len(setExprs) == 0 {
		log.Error(context.Background(), fmt.Sprintf("upsert: no columns to update after insert failure"))
		return nil, errors.New("no columns to update")
	}

	pkVal := v.Field(pkIdx).Interface()
	whereClause := fmt.Sprintf("%s = ?", pkCol)
	updateSQL := fmt.Sprintf("ALTER TABLE %s UPDATE %s WHERE %s", r.table, strings.Join(setExprs, ", "), whereClause)

	args := append(setVals, pkVal)
	if err := r.client.conn.Exec(ctx, updateSQL, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("upsert update failed: %v", err))
		return nil, errors.New("upsert update failed")
	}

	// 读取更新后的记录并返回（注意 mutation 可能异步）
	var rawResults []any
	creator := func() any {
		var e ENTITY
		return &e
	}
	selectSQL := fmt.Sprintf("SELECT * FROM %s WHERE %s LIMIT 1", r.table, whereClause)
	if err := r.client.Query(ctx, creator, &rawResults, selectSQL, pkVal); err != nil {
		log.Error(context.Background(), fmt.Sprintf("read upserted record failed: %v", err))
		return nil, errors.New("read upserted record failed")
	}
	if len(rawResults) == 0 {
		return nil, nil
	}
	if ptr, ok := rawResults[0].(*ENTITY); ok {
		return r.mapper.ToDTO(ptr), nil
	}
	log.Error(context.Background(), fmt.Sprintf("unexpected result type after upsert"))
	return nil, errors.New("unexpected result type after upsert")
}

// UpsertX 使用传入的 db（可包含 Where/其他 scope）执行插入或冲突更新，支持 updateMask 指定冲突时更新的字段，返回受影响行数
func (r *Repository[DTO, ENTITY]) UpsertX(ctx context.Context, dto *DTO, updateMask *fieldmaskpb.FieldMask) (int64, error) {
	if r.client == nil {
		return 0, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return 0, errors.New("table is empty")
	}
	if dto == nil {
		return 0, errors.New("dto is nil")
	}

	// 规范 updateMask 路径
	field.NormalizeFieldMaskPaths(updateMask)
	mask := field.MaskSet(updateMask)

	// DTO -> ENTITY
	ent := r.mapper.ToEntity(dto)

	// 反射实体，验证类型
	v := reflect.ValueOf(ent)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return 0, errors.New("entity must be a struct or pointer to struct")
	}
	t := v.Type()

	// 识别主键索引与列名（优先： tag `pk:"true"`，其次列名/json 为 id 或 字段名 为 id）
	pkIdx := -1
	var pkCol string
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		if sf.Tag.Get("pk") == "true" {
			pkIdx = i
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		if pkIdx == -1 {
			lc := strings.ToLower(col)
			if lc == "id" || strings.ToLower(sf.Name) == "id" {
				pkIdx = i
			}
		}
		if pkIdx == i {
			pkCol = col
		}
	}

	// 构建 INSERT 列与值（包含主键）
	cols := make([]string, 0)
	vals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		cols = append(cols, col)
		vals = append(vals, v.Field(i).Interface())
	}

	if len(cols) == 0 {
		return 0, errors.New("no columns to insert")
	}

	placeholders := strings.Repeat("?,", len(cols))
	placeholders = strings.TrimRight(placeholders, ",")
	insertSQL := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", r.table, strings.Join(cols, ","), placeholders)

	// 先尝试 INSERT
	if err := r.client.conn.Exec(ctx, insertSQL, vals...); err == nil {
		// 插入成功
		return 1, nil
	}

	// INSERT 失败，转为 UPDATE（需要主键）
	if pkIdx == -1 || pkCol == "" {
		log.Error(context.Background(), fmt.Sprintf("upsert insert failed and primary key not found"))
		return 0, errors.New("upsert failed and primary key not found")
	}

	// 构建 UPDATE 的 set 列与值（排除主键），受 updateMask 控制或默认非零字段
	setExprs := make([]string, 0)
	setVals := make([]any, 0)
	for i := 0; i < t.NumField(); i++ {
		if i == pkIdx {
			continue
		}
		sf := t.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}

		if len(mask) > 0 {
			if !mask[sf.Name] && !mask[col] {
				continue
			}
		} else {
			if v.Field(i).IsZero() {
				continue
			}
		}

		setExprs = append(setExprs, fmt.Sprintf("%s = ?", col))
		setVals = append(setVals, v.Field(i).Interface())
	}

	if len(setExprs) == 0 {
		log.Error(context.Background(), fmt.Sprintf("upsert: no columns to update after insert failure"))
		return 0, errors.New("no columns to update")
	}

	pkVal := v.Field(pkIdx).Interface()
	whereClause := fmt.Sprintf("%s = ?", pkCol)
	updateSQL := fmt.Sprintf("ALTER TABLE %s UPDATE %s WHERE %s", r.table, strings.Join(setExprs, ", "), whereClause)

	args := append(setVals, pkVal)
	if err := r.client.conn.Exec(ctx, updateSQL, args...); err != nil {
		log.Error(context.Background(), fmt.Sprintf("upsert update failed: %v", err))
		return 0, errors.New("upsert update failed")
	}

	// ClickHouse Exec 通常不提供 RowsAffected，成功则返回 1（表示已提交 mutation）
	return 1, nil
}

// Delete 使用传入的 db（可包含 Where）删除记录
func (r *Repository[DTO, ENTITY]) Delete(ctx context.Context, notSoftDelete bool) (int64, error) {
	if r.client == nil {
		return 0, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return 0, errors.New("table is empty")
	}

	// 硬删除：清空表
	if notSoftDelete {
		// 租户业务视图下不能 TRUNCATE 整张共享表（会误删他租户数据）。
		if viewer.IsTenantScopedType[ENTITY]() {
			dec, err := viewer.EnforceTenant(ctx)
			if err != nil {
				return 0, err
			}
			if dec.Enforce {
				return 0, errors.New("hard delete (truncate) not allowed in tenant context on tenant-scoped table")
			}
		}
		aSql := fmt.Sprintf("TRUNCATE TABLE %s", r.table)
		if err := r.client.conn.Exec(ctx, aSql); err != nil {
			log.Error(context.Background(), fmt.Sprintf("TRUNCATE TABLE failed: %v", err))
			return 0, errors.New("delete failed")
		}
		// ClickHouse Exec 通常不提供 RowsAffected，成功则返回 1
		return 1, nil
	}

	// 软删除：通过反射获取 ENTITY 类型（避免 var e ENTITY 导致的 nil Type 问题）
	t := reflect.TypeOf((*ENTITY)(nil)).Elem()
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return 0, errors.New("entity must be a struct type")
	}

	// 查找可能的 deleted_at 字段（支持 tag: db/ch/json 或 字段名）
	deletedCol := ""
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		// skip unexported
		if sf.PkgPath != "" {
			continue
		}
		col := sf.Tag.Get("db")
		if col == "" {
			col = sf.Tag.Get("ch")
		}
		if col == "" {
			col = sf.Tag.Get("json")
			if idx := strings.Index(col, ","); idx != -1 {
				col = col[:idx]
			}
		}
		if col == "" {
			col = strings.ToLower(sf.Name)
		}
		lc := strings.ToLower(col)
		nameLc := strings.ToLower(sf.Name)
		if lc == "deleted_at" || lc == "deletedat" || nameLc == "deleted_at" || nameLc == "deletedat" {
			deletedCol = col
			break
		}
	}

	if deletedCol == "" {
		return 0, errors.New("soft delete not supported: deleted_at field not found on entity")
	}

	// 租户行级强制：tenant-scoped 实体在租户业务视图下限定 UPDATE 到当前租户行。
	// 平台/系统视图放行 WHERE 1（全表软删除）。
	var tenantClause string
	var tenantArg any
	if viewer.IsTenantScopedType[ENTITY]() {
		dec, err := viewer.EnforceTenant(ctx)
		if err != nil {
			return 0, err
		}
		if dec.Enforce {
			tenantClause = " AND tenant_id = ?"
			tenantArg = dec.TenantID
		}
	}

	var aSql string
	if tenantArg != nil {
		aSql = fmt.Sprintf("ALTER TABLE %s UPDATE %s = now() WHERE 1%s", r.table, deletedCol, tenantClause)
		if err := r.client.conn.Exec(ctx, aSql, tenantArg); err != nil {
			log.Error(context.Background(), fmt.Sprintf("soft delete (update deleted_at) failed: %v", err))
			return 0, errors.New("delete failed")
		}
	} else {
		aSql = fmt.Sprintf("ALTER TABLE %s UPDATE %s = now() WHERE 1", r.table, deletedCol)
		if err := r.client.conn.Exec(ctx, aSql); err != nil {
			log.Error(context.Background(), fmt.Sprintf("soft delete (update deleted_at) failed: %v", err))
			return 0, errors.New("delete failed")
		}
	}

	// ClickHouse Exec 通常不提供 RowsAffected，成功则返回 1
	return 1, nil
}

// SoftDelete 对符合 whereSelectors 的记录执行软删除
// whereSelectors: 应用到查询的 where scopes（按顺序）
func (r *Repository[DTO, ENTITY]) SoftDelete(ctx context.Context) (int64, error) {
	return r.Delete(ctx, false)
}

// Exists 使用传入的 db（可包含 Where）检查是否存在记录
func (r *Repository[DTO, ENTITY]) Exists(ctx context.Context, baseWhere string, whereArgs ...any) (bool, error) {
	if r.client == nil {
		return false, errors.New("clickhouse client is nil")
	}
	if r.table == "" {
		return false, errors.New("table is empty")
	}

	// 展开单个切片参数为独立参数
	if len(whereArgs) == 1 {
		v := reflect.ValueOf(whereArgs[0])
		if v.IsValid() && v.Kind() == reflect.Slice {
			expanded := make([]any, v.Len())
			for i := 0; i < v.Len(); i++ {
				expanded[i] = v.Index(i).Interface()
			}
			whereArgs = expanded
		}
	}

	// 租户行级强制：tenant-scoped 实体追加 tenant_id 谓词（仅 tenant 实体）。
	var err2 error
	baseWhere, whereArgs, err2 = InjectTenantFilterIntoBaseWhere[ENTITY](ctx, baseWhere, whereArgs)
	if err2 != nil {
		return false, err2
	}

	sqlStr := fmt.Sprintf("SELECT 1 FROM %s", r.table)
	bw := strings.TrimSpace(baseWhere)
	if bw != "" {
		if !strings.HasPrefix(strings.ToUpper(bw), "WHERE") {
			sqlStr += " WHERE " + bw
		} else {
			sqlStr += " " + bw
		}
	}
	sqlStr += " LIMIT 1"

	row := r.client.conn.QueryRow(ctx, sqlStr, whereArgs...)
	var dummy uint8
	if err := row.Scan(&dummy); err != nil {
		// 没有行时部分驱动返回 sql.ErrNoRows
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		// 有些驱动可能返回包含 "no rows" 的错误字符串
		if strings.Contains(strings.ToLower(err.Error()), "no rows") || strings.Contains(strings.ToLower(err.Error()), "not found") {
			return false, nil
		}
		log.Error(context.Background(), fmt.Sprintf("exists query failed: %v", err))
		return false, errors.New("exists query failed")
	}
	return true, nil
}
