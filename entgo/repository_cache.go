package entgo

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/cache"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/viewer"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) WithCache(
	redisClient *redis.Client,
	prefix string,
	singleTTL time.Duration,
	listTTL time.Duration,
) *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
] {
	// 没有 Redis 客户端时，不启用缓存（保持 cacheSupport* 为 nil），
	// 让带缓存的方法自动降级为普通查询，而不是构造一个持有 nil redis 的支持对象导致后续 panic。
	if redisClient == nil {
		return r
	}

	r.cacheKeyPrefix = prefix
	r.cacheTTL = singleTTL
	r.cacheListTTL = listTTL
	r.cacheRedisClient = redisClient

	r.cacheSupportSingle = cache.NewCacheSupport[DTO](redisClient, singleTTL, nil)
	r.cacheSupportList = cache.NewCacheSupport[PagingResult[DTO]](redisClient, listTTL, nil)

	return r
}

func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) WithCacheFromRedis(
	redisClient *redis.Client,
	prefix string,
	ttl time.Duration,
) *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
] {
	return r.WithCache(redisClient, prefix, ttl, ttl/3)
}

// viewMaskFingerprint 生成 FieldMask 的稳定指纹（排序后哈希），用于单条缓存 key。
// 不同 viewMask 的返回字段不同，共享缓存会把全字段的返回泄露给受限掩码的调用方。
func viewMaskFingerprint(viewMask *fieldmaskpb.FieldMask) string {
	if viewMask == nil || len(viewMask.GetPaths()) == 0 {
		return "all"
	}
	paths := append([]string(nil), viewMask.GetPaths()...)
	sort.Strings(paths)
	sum := md5.Sum([]byte(strings.Join(paths, "|")))
	return hex.EncodeToString(sum[:8])
}

// escapeScanPattern 转义 Redis MATCH 模式中的通配符，防止字符串主键携带
// * ? [ 时超范围匹配、误删其他记录的缓存。
func escapeScanPattern(s string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`).Replace(s)
}

// generateCacheKey 生成单条记录的缓存 key
// tenantID/userID/viewMask 作为 key 的维度，确保不同租户、同租户内不同访问者
// （隐私规则可能对同一行返回不同结果）、不同字段掩码的缓存互不串扰。
// 示例: "user:t:42:u:7:m:hash123:id:123"
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) generateCacheKey(vc viewer.Context, id any, viewMask *fieldmaskpb.FieldMask) string {
	return fmt.Sprintf("%st:%d:u:%d:m:%s:id:%v",
		r.cacheKeyPrefix, vc.TenantID(), vc.UserID(), viewMaskFingerprint(viewMask), id)
}

// generateListCacheKey 生成列表查询的缓存 key（基于 viewer 身份 + filter + sort + page 的 hash）
// 示例: "user:list:hash_abc123"
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) generateListCacheKey(vc viewer.Context, req *paginationV1.PagingRequest) (string, error) {
	if req == nil {
		return "", errors.New("paging request is nil")
	}

	var sig strings.Builder
	sig.WriteString(r.cacheKeyPrefix)
	// 租户 + 访问者身份维度：数据权限（SELF/UNIT/USER/ALL 等）作用于查询结果，
	// 缺少该维度会导致同租户下不同权限用户共享缓存，造成越权读到他人数据。
	sig.WriteString(fmt.Sprintf("t:%d:u:%d:ou:%d:", vc.TenantID(), vc.UserID(), vc.OrgUnitID()))
	for _, ds := range vc.DataScope() {
		sig.WriteString(fmt.Sprintf("ds:%s:%v:", ds.ScopeType, ds.TargetIDs))
	}
	sig.WriteString("list:")

	// 1. 分页参数（指针字段必须判空）
	if req.Page != nil {
		sig.WriteString(fmt.Sprintf("p%d:", *req.Page))
	}
	if req.PageSize != nil {
		sig.WriteString(fmt.Sprintf("s%d:", *req.PageSize))
	}
	if req.Offset != nil {
		sig.WriteString(fmt.Sprintf("o%d:", *req.Offset))
	}
	if req.Limit != nil {
		sig.WriteString(fmt.Sprintf("l%d:", *req.Limit))
	}
	// token 先校验解码为 lastID 再入 key（同 PaginationRequest 变体）：
	// 防刷缓存基数 + 等价游标同 key；非法 token 拒绝（fail-closed，不落缓存）。
	if req.GetToken() != "" {
		lastID, ok := pagination.VerifyAndDecode(req.GetToken(), pagination.TokenSecret())
		if !ok {
			return "", errors.New("invalid pagination token")
		}
		sig.WriteString(fmt.Sprintf("tlast:%d:", lastID))
	}

	// 2. Filter 表达式 / 字符串过滤器（Query / Filter 同样必须纳入 key，避免不同查询条件碰撞）
	if req.GetFilterExpr() != nil {
		filterBytes, err := proto.Marshal(req.GetFilterExpr())
		if err != nil {
			return "", fmt.Errorf("marshal filter: %w", err)
		}
		sig.WriteString(fmt.Sprintf("f:%s:", base64.RawURLEncoding.EncodeToString(filterBytes)))
	}
	if q := req.GetQuery(); q != "" {
		sig.WriteString(fmt.Sprintf("q:%s:", q))
	}
	if f := req.GetFilter(); f != "" {
		sig.WriteString(fmt.Sprintf("fs:%s:", f))
	}
	if req.GetNoPaging() {
		sig.WriteString("np:1:")
	}

	// 3. OrderBy / Sorting
	if ob := req.GetOrderBy(); ob != "" {
		sig.WriteString(fmt.Sprintf("ob:%s:", ob))
	}
	for _, sort := range req.GetSorting() {
		sig.WriteString(fmt.Sprintf("s:%s:%s:", sort.GetField(), sort.GetDirection()))
	}

	// 4. FieldMask（影响返回字段）
	if req.GetFieldMask() != nil && len(req.GetFieldMask().Paths) > 0 {
		paths := strings.Join(req.GetFieldMask().Paths, ",")
		sig.WriteString(fmt.Sprintf("fm:%s:", paths))
	}

	// 5. 计算短 hash 避免 key 过长
	hash := md5.Sum([]byte(sig.String()))
	return fmt.Sprintf("%slist:%s", r.cacheKeyPrefix, hex.EncodeToString(hash[:8])), nil
}

// generateListCacheKeyFromPagination 从 PaginationRequest 生成缓存 key
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) generateListCacheKeyFromPagination(vc viewer.Context, req *paginationV1.PaginationRequest) (string, error) {
	if req == nil {
		return "", errors.New("pagination request is nil")
	}

	var sig strings.Builder
	sig.WriteString(r.cacheKeyPrefix)
	// 租户 + 访问者身份维度（同 generateListCacheKey）
	sig.WriteString(fmt.Sprintf("t:%d:u:%d:ou:%d:", vc.TenantID(), vc.UserID(), vc.OrgUnitID()))
	for _, ds := range vc.DataScope() {
		sig.WriteString(fmt.Sprintf("ds:%s:%v:", ds.ScopeType, ds.TargetIDs))
	}
	sig.WriteString("list:")

	// 1. 分页参数（根据不同类型的分页方式）
	switch paginationType := req.GetPaginationType().(type) {
	case *paginationV1.PaginationRequest_OffsetBased:
		if paginationType.OffsetBased != nil {
			sig.WriteString(fmt.Sprintf("o%d:l%d:", paginationType.OffsetBased.GetOffset(), paginationType.OffsetBased.GetLimit()))
		}
	case *paginationV1.PaginationRequest_PageBased:
		if paginationType.PageBased != nil {
			sig.WriteString(fmt.Sprintf("p%d:s%d:", paginationType.PageBased.GetPage(), paginationType.PageBased.GetPageSize()))
		}
	case *paginationV1.PaginationRequest_TokenBased:
		if paginationType.TokenBased != nil {
			// token 先校验并解码为 lastID 再参与 key：既避免攻击者用随机 token
			// 无限刷高缓存基数，也保证等价 token（同一游标）命中同一缓存。
			lastID, ok := pagination.VerifyAndDecode(paginationType.TokenBased.GetToken(), pagination.TokenSecret())
			if !ok {
				return "", errors.New("invalid pagination token")
			}
			sig.WriteString(fmt.Sprintf("tlast:%d:s%d:", lastID, paginationType.TokenBased.GetPageSize()))
		}
	}

	// 2. Filter 表达式 / 字符串过滤器（Query / Filter 同样必须纳入 key）
	if req.GetFilterExpr() != nil {
		filterBytes, err := proto.Marshal(req.GetFilterExpr())
		if err != nil {
			return "", fmt.Errorf("marshal filter: %w", err)
		}
		sig.WriteString(fmt.Sprintf("f:%s:", base64.RawURLEncoding.EncodeToString(filterBytes)))
	}
	if q := req.GetQuery(); q != "" {
		sig.WriteString(fmt.Sprintf("q:%s:", q))
	}
	if f := req.GetFilter(); f != "" {
		sig.WriteString(fmt.Sprintf("fs:%s:", f))
	}

	// 3. OrderBy / Sorting
	if ob := req.GetOrderBy(); ob != "" {
		sig.WriteString(fmt.Sprintf("ob:%s:", ob))
	}
	for _, sort := range req.GetSorting() {
		sig.WriteString(fmt.Sprintf("s:%s:%s:", sort.GetField(), sort.GetDirection()))
	}

	// 4. FieldMask
	if req.GetFieldMask() != nil && len(req.GetFieldMask().Paths) > 0 {
		paths := strings.Join(req.GetFieldMask().Paths, ",")
		sig.WriteString(fmt.Sprintf("fm:%s:", paths))
	}

	// 5. 计算短 hash
	hash := md5.Sum([]byte(sig.String()))
	return fmt.Sprintf("%slist:%s", r.cacheKeyPrefix, hex.EncodeToString(hash[:8])), nil
}

// GetByIDWithCache 根据ID带缓存的单条查询
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) GetByIDWithCache(
	ctx context.Context,
	builder QueryBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	id any,
	viewMask *fieldmaskpb.FieldMask,
	opts ...cache.Option,
) (*DTO, error) {
	if r.cacheSupportSingle == nil {
		// 降级：直接查询
		return r.Get(ctx, builder, viewMask)
	}

	cacheKey := r.generateCacheKey(viewer.MustFromContext(ctx), id, viewMask)

	dto, err := r.cacheSupportSingle.GetOrLoad(
		ctx,
		cacheKey,
		func(ctx context.Context) (*DTO, error) {
			return r.Get(ctx, builder, viewMask)
		},
		opts...,
	)
	return dto, err
}

// ListWithPagingCache 带缓存的分页列表查询
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) ListWithPagingCache(
	ctx context.Context,
	builder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	countBuilder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	req *paginationV1.PagingRequest,
	opts ...cache.Option,
) (*PagingResult[DTO], error) {
	// 未配置缓存 → 降级
	if r.cacheSupportList == nil {
		return r.ListWithPaging(ctx, builder, countBuilder, req)
	}

	cacheKey, err := r.generateListCacheKey(viewer.MustFromContext(ctx), req)
	if err != nil {
		log.Warn(context.Background(), fmt.Sprintf("generate list cache key failed: %v, fallback to db", err))
		return r.ListWithPaging(ctx, builder, countBuilder, req)
	}

	// 使用 GetOrLoad 加载列表
	// 注意：这里缓存的是整个分页结果（包含 total）
	pageResult, err := r.cacheSupportList.GetOrLoad(
		ctx,
		cacheKey,
		func(ctx context.Context) (*PagingResult[DTO], error) {
			return r.ListWithPaging(ctx, builder, countBuilder, req)
		},
		opts...,
	)

	return pageResult, err
}

// ListWithPaginationCache 带缓存的通用分页列表查询
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) ListWithPaginationCache(
	ctx context.Context,
	builder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	countBuilder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	req *paginationV1.PaginationRequest,
	opts ...cache.Option,
) (*PagingResult[DTO], error) {
	// 未配置缓存 → 降级
	if r.cacheSupportList == nil {
		return r.ListWithPagination(ctx, builder, countBuilder, req)
	}

	// 生成缓存键（复用 PagingRequest 的逻辑，需要转换）
	cacheKey, err := r.generateListCacheKeyFromPagination(viewer.MustFromContext(ctx), req)
	if err != nil {
		log.Warn(context.Background(), fmt.Sprintf("generate list cache key failed: %v, fallback to db", err))
		return r.ListWithPagination(ctx, builder, countBuilder, req)
	}

	// 使用 GetOrLoad 加载列表
	pageResult, err := r.cacheSupportList.GetOrLoad(
		ctx,
		cacheKey,
		func(ctx context.Context) (*PagingResult[DTO], error) {
			return r.ListWithPagination(ctx, builder, countBuilder, req)
		},
		opts...,
	)

	return pageResult, err
}

// ListTreeWithPagingCache 带缓存的树形分页列表查询
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) ListTreeWithPagingCache(
	ctx context.Context,
	builder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	countBuilder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	req *paginationV1.PagingRequest,
	opts ...cache.Option,
) (*PagingResult[DTO], error) {
	// 未配置缓存 → 降级
	if r.cacheSupportList == nil {
		return r.ListTreeWithPaging(ctx, builder, countBuilder, req)
	}

	cacheKey, err := r.generateListCacheKey(viewer.MustFromContext(ctx), req)
	if err != nil {
		log.Warn(context.Background(), fmt.Sprintf("generate list cache key failed: %v, fallback to db", err))
		return r.ListTreeWithPaging(ctx, builder, countBuilder, req)
	}

	// 使用 GetOrLoad 加载列表
	pageResult, err := r.cacheSupportList.GetOrLoad(
		ctx,
		cacheKey,
		func(ctx context.Context) (*PagingResult[DTO], error) {
			return r.ListTreeWithPaging(ctx, builder, countBuilder, req)
		},
		opts...,
	)

	return pageResult, err
}

// ListTreeWithPaginationCache 带缓存的树形通用分页列表查询
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) ListTreeWithPaginationCache(
	ctx context.Context,
	builder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	countBuilder ListBuilder[ENT_QUERY, ENT_SELECT, ENTITY],
	req *paginationV1.PaginationRequest,
	opts ...cache.Option,
) (*PagingResult[DTO], error) {
	// 未配置缓存 → 降级
	if r.cacheSupportList == nil {
		return r.ListTreeWithPagination(ctx, builder, countBuilder, req)
	}

	cacheKey, err := r.generateListCacheKeyFromPagination(viewer.MustFromContext(ctx), req)
	if err != nil {
		log.Warn(context.Background(), fmt.Sprintf("generate list cache key failed: %v, fallback to db", err))
		return r.ListTreeWithPagination(ctx, builder, countBuilder, req)
	}

	// 使用 GetOrLoad 加载列表
	pageResult, err := r.cacheSupportList.GetOrLoad(
		ctx,
		cacheKey,
		func(ctx context.Context) (*PagingResult[DTO], error) {
			return r.ListTreeWithPagination(ctx, builder, countBuilder, req)
		},
		opts...,
	)

	return pageResult, err
}

// CreateWithCache 创建记录 + 失效相关缓存
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) CreateWithCache(
	ctx context.Context,
	builder CreateBuilder[ENTITY],
	dto *DTO,
	createMask *fieldmaskpb.FieldMask,
	doCreateFieldFunc func(dto *DTO),
) (*DTO, error) {
	// 1. 执行创建
	result, err := r.Create(ctx, builder, dto, createMask, doCreateFieldFunc)
	if err != nil {
		return nil, err
	}

	// 2. 失效缓存（假设 ENTITY 有 ID 字段，且创建后已填充）
	// 需从 result 或 dto 中提取新记录的 id
	if id := r.extractIDFromDTO(result); id != nil {
		r.invalidateCache(ctx, id)
	}

	return result, nil
}

// UpdateWithCache 更新记录 + 失效缓存
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) UpdateWithCache(
	ctx context.Context,
	builder UpdateOneBuilder[ENT_UPDATE_ONE, PREDICATE, ENTITY],
	dto *DTO,
	updateMask *fieldmaskpb.FieldMask,
	doUpdateFieldFunc func(dto *DTO),
	predicates ...PREDICATE,
) (*DTO, error) {
	// 1. 执行更新
	result, err := r.UpdateOne(ctx, builder, dto, updateMask, doUpdateFieldFunc, predicates...)
	if err != nil {
		return nil, err
	}

	// 2. 失效缓存
	if id := r.extractIDFromDTO(result); id != nil {
		r.invalidateCache(ctx, id)
	}

	return result, nil
}

// DeleteWithCache 删除记录 + 失效缓存
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) DeleteWithCache(
	ctx context.Context,
	builder DeleteBuilder[ENT_DELETE, PREDICATE],
	id any,
	predicates ...PREDICATE,
) (int, error) {
	// 1. 执行删除
	affected, err := r.Delete(ctx, builder, predicates...)
	if err != nil {
		return 0, err
	}

	// 2. 失效缓存
	if affected > 0 {
		r.invalidateCache(ctx, id)
	}

	return affected, nil
}

// extractIDFromDTO 从 DTO 中提取主键值（简化版）
// ⚠️ 生产环境建议：通过反射解析 DTO 的 `json:"id"` 或 `gorm:"primaryKey"` tag
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) extractIDFromDTO(dto *DTO) any {
	if dto == nil {
		return nil
	}
	// 示例：假设 DTO 有 GetId() 方法（可由 protobuf 生成）
	// 实际应根据项目规范实现
	// 这里用类型断言演示（需 DTO 实现接口）
	type IDGetter interface {
		GetId() int64
	}
	if getter, ok := any(dto).(IDGetter); ok {
		return getter.GetId()
	}
	return nil
}

// invalidateCache 删除单条 + 列表缓存（写操作后调用）
func (r *Repository[
	ENT_QUERY, ENT_SELECT,
	ENT_CREATE, ENT_CREATE_BULK,
	ENT_UPDATE, ENT_UPDATE_ONE,
	ENT_DELETE,
	PREDICATE, DTO, ENTITY,
]) invalidateCache(ctx context.Context, id any) {
	if r.cacheSupportSingle == nil {
		return
	}

	// 删除单条缓存。key 含 userID 维度（不同访问者的隐私过滤结果可能不同），
	// 因此按模式清除该记录在所有用户下的副本： <prefix>t:<tid>:u:<uid>:id:<id>
	if r.cacheRedisClient != nil {
		pattern := r.cacheKeyPrefix + "t:*:u:*:m:*:id:" + escapeScanPattern(fmt.Sprintf("%v", id))
		var keys []string
		iter := r.cacheRedisClient.Scan(ctx, 0, pattern, 100).Iterator()
		for iter.Next(ctx) {
			keys = append(keys, iter.Val())
		}
		if err := iter.Err(); err == nil && len(keys) > 0 {
			_ = r.cacheRedisClient.Del(ctx, keys...).Err()
		}
	} else {
		// 无原始 client 时退化为删除当前访问者的副本
		vc := viewer.MustFromContext(ctx)
		_ = r.cacheSupportSingle.Cache.Del(ctx, r.generateCacheKey(vc, id, nil))
	}
	// 注意：列表缓存的 key 生成依赖于查询参数，无法直接删除
	// 生产环境建议使用 Redis 的 key pattern 删除（如 "user:list:*"），但要谨慎使用以避免误删
}
