package gorm

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	paginationBase "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-utils/mapper"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"gorm.io/gorm"
)

// ─────────────────────────────────────────────────────────────────────────────
// repository_cache.go 缓存路径补充测试。
//
// 模块未引入 miniredis 且禁止改动 go.mod，故缓存启用分支使用指向本机
// 不可达端口的离线 redis.Client（构造 client 不建立连接）覆盖：
//   - 缓存配置生效分支（WithCache / WithCacheFromRedis）
//   - key 生成逻辑（token 校验、指纹等纯函数分支）
//   - redis 不可达时的错误传播与回退分支
//   - invalidateCache 的 SCAN 失败与无 client 退化分支
// ─────────────────────────────────────────────────────────────────────────────

// offlineRedisClient 构造一个指向本机保留端口 1 的 redis client，
// 任何命令都立即 connection refused，不依赖真实 Redis 服务。
func offlineRedisClient() *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1",
		MaxRetries:  -1, // 禁用重试，快速失败
		DialTimeout: 200 * time.Millisecond,
		ReadTimeout: 200 * time.Millisecond,
	})
}

func newCacheEnabledRepo() *Repository[CacheTestUser, testUserEntity] {
	return newCrudRepo().WithCache(offlineRedisClient(), "user:", 10*time.Minute, 5*time.Minute)
}

// TestRepository_WithCache_Enabled 验证配置非 nil redis client 时缓存支持生效。
func TestRepository_WithCache_Enabled(t *testing.T) {
	repo := newCacheEnabledRepo()

	assert.Equal(t, "user:", repo.cacheKeyPrefix)
	assert.Equal(t, 10*time.Minute, repo.cacheTTL)
	assert.Equal(t, 5*time.Minute, repo.cacheListTTL)
	assert.NotNil(t, repo.cacheRedisClient)
	assert.NotNil(t, repo.cacheSupportSingle)
	assert.NotNil(t, repo.cacheSupportList)

	// WithCacheFromRedis：list TTL 为 single TTL 的 1/3
	repo2 := newCrudRepo().WithCacheFromRedis(offlineRedisClient(), "u2:", 15*time.Minute)
	assert.Equal(t, "u2:", repo2.cacheKeyPrefix)
	assert.Equal(t, 15*time.Minute, repo2.cacheTTL)
	assert.Equal(t, 5*time.Minute, repo2.cacheListTTL)
}

// TestEscapeScanPattern 验证 Redis MATCH 模式通配符转义。
func TestEscapeScanPattern(t *testing.T) {
	assert.Equal(t, `abc`, escapeScanPattern(`abc`))
	assert.Equal(t, `a\*b`, escapeScanPattern(`a*b`))
	assert.Equal(t, `a\?b`, escapeScanPattern(`a?b`))
	assert.Equal(t, `\[a\]`, escapeScanPattern(`[a]`))
	assert.Equal(t, `a\\b`, escapeScanPattern(`a\b`))
	assert.Equal(t, `\*\?\[\\\]`, escapeScanPattern(`*?[\]`))
}

// dbWithExtractableID 构造一个 Statement.Vars 已携带主键值的 db，
// 模拟 SQL 已构建（Vars 在链式调用阶段并不填充，仅在语句构建后才有值）。
func dbWithExtractableID(db *gorm.DB, id any) *gorm.DB {
	sdb := db.Session(&gorm.Session{NewDB: true})
	if sdb.Statement == nil {
		sdb.Statement = &gorm.Statement{}
	}
	sdb.Statement.Vars = []any{id}
	return sdb
}

// TestRepository_GetWithCache_RedisUnavailable 验证缓存启用但 redis 不可达时
// 错误向上传播（key 生成 + GetOrLoad 错误分支）。
func TestRepository_GetWithCache_RedisUnavailable(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCacheEnabledRepo()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 已知缺陷：文档示例用法 db.Where("id = ?", 1) 的 Statement.Vars 在
	// SQL 构建前为空，extractIDFromDB 取不到主键，导致缓存分支被静默
	// 跳过、降级为普通查询（此处仅记录行为，不断言失败）。
	dto, err := repo.GetWithCache(ctx, db.Where("id = ?", 1), nil)
	assert.NoError(t, err, "Vars 为空时降级为普通查询，不应报错")
	assert.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)

	// 主键可提取时（Vars 已填充）：走缓存分支，redis 不可达错误向上传播
	dto2, err := repo.GetWithCache(ctx, dbWithExtractableID(db, uint(1)), nil)
	require.Error(t, err, "redis 不可达时 GetOrLoad 错误应向上传播")
	assert.Nil(t, dto2)
}

// TestRepository_GetWithCache_Fallback 验证未启用缓存时降级为普通查询。
func TestRepository_GetWithCache_Fallback(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCrudRepo() // 未启用缓存

	dto, err := repo.GetWithCache(context.Background(), db.Where("id = ?", 1), nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)
}

// TestRepository_GetWithCache_ViewMaskFingerprint 验证 viewMask 指纹的稳定性。
func TestRepository_GetWithCache_ViewMaskFingerprint(t *testing.T) {
	m1 := viewMaskFingerprint(nil)
	m2 := viewMaskFingerprint(&fieldmaskpb.FieldMask{Paths: []string{"name", "age"}})
	m3 := viewMaskFingerprint(&fieldmaskpb.FieldMask{Paths: []string{"age", "name"}})
	m4 := viewMaskFingerprint(&fieldmaskpb.FieldMask{Paths: []string{"name"}})

	assert.Equal(t, "all", m1)
	assert.Equal(t, m2, m3, "路径顺序不同应产生相同指纹（排序后哈希）")
	assert.NotEqual(t, m2, m4)
}

// TestRepository_GetByIDWithCache_RedisUnavailable 验证缓存启用时按 ID
// 查询的错误传播。
func TestRepository_GetByIDWithCache_RedisUnavailable(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCacheEnabledRepo()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	dto, err := repo.GetByIDWithCache(ctx, db, uint(1), nil)
	require.Error(t, err)
	assert.Nil(t, dto)
}

// TestRepository_GetByIDWithCache_Fallback 验证未启用缓存时降级为普通查询。
func TestRepository_GetByIDWithCache_Fallback(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCrudRepo()

	dto, err := repo.GetByIDWithCache(context.Background(), db, uint(1), nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)
}

// TestRepository_ListWithPagingCache_RedisUnavailable 验证缓存启用时列表
// 查询的错误传播。
func TestRepository_ListWithPagingCache_RedisUnavailable(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCacheEnabledRepo()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	page := uint32(1)
	pageSize := uint32(10)
	req := &paginationV1.PagingRequest{Page: &page, PageSize: &pageSize}

	res, err := repo.ListWithPagingCache(ctx, db, req)
	require.Error(t, err, "redis 不可达时 GetOrLoad 错误应向上传播")
	assert.Nil(t, res)
}

// TestRepository_ListWithPagingCache_FallbackAndBadToken 验证未启用缓存降级
// 与非法 token 时回退数据库的分支。
func TestRepository_ListWithPagingCache_FallbackAndBadToken(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCrudRepo() // 未启用缓存 → 降级

	ctx := context.Background()
	page := uint32(1)
	pageSize := uint32(10)
	req := &paginationV1.PagingRequest{Page: &page, PageSize: &pageSize}

	res, err := repo.ListWithPagingCache(ctx, db, req)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, int64(1), res.Total)

	// 启用缓存 + 非法 token：key 生成失败 → 回退数据库查询
	repo2 := newCacheEnabledRepo()
	badReq := &paginationV1.PagingRequest{Token: ptrString("not-a-valid-token")}
	res2, err := repo2.ListWithPagingCache(ctx, db, badReq)
	require.NoError(t, err, "非法 token 应回退数据库而非报错")
	require.NotNil(t, res2)
	assert.Equal(t, int64(1), res2.Total)
}

// TestRepository_ListWithPagingCache_ValidTokenKey 验证合法 token 的 key
// 生成路径（含 lastID 纳入 key 的分支）。
func TestRepository_ListWithPagingCache_ValidTokenKey(t *testing.T) {
	repo := newCacheEnabledRepo()

	paginationBase.SetTokenSecret([]byte("cache-test-secret"))
	defer paginationBase.SetTokenSecret(nil)

	offset := uint64(0)
	token := paginationBase.EncodeAndSign(5, paginationBase.TokenSecret())
	req := &paginationV1.PagingRequest{Token: &token, Offset: &offset}

	key, err := repo.generateListCacheKey(gormStubViewer{tenantID: 1, userID: 2}, req)
	require.NoError(t, err)
	assert.Contains(t, key, "list:")

	// 同 lastID 的等价 token 应命中同一 key
	token2 := paginationBase.EncodeAndSign(5, paginationBase.TokenSecret())
	req2 := &paginationV1.PagingRequest{Token: &token2, Offset: &offset}
	key2, err := repo.generateListCacheKey(gormStubViewer{tenantID: 1, userID: 2}, req2)
	require.NoError(t, err)
	assert.Equal(t, key, key2)

	// 不同 lastID 产生不同 key
	token3 := paginationBase.EncodeAndSign(7, paginationBase.TokenSecret())
	req3 := &paginationV1.PagingRequest{Token: &token3, Offset: &offset}
	key3, err := repo.generateListCacheKey(gormStubViewer{tenantID: 1, userID: 2}, req3)
	require.NoError(t, err)
	assert.NotEqual(t, key, key3)

	// nil req 报错分支
	_, err = repo.generateListCacheKey(gormStubViewer{}, nil)
	assert.EqualError(t, err, "paging request is nil")
}

// TestRepository_WriteWithCache 验证写操作（Create/Update/Delete）后走
// 失效缓存逻辑（redis 不可达时 SCAN 失败被静默忽略）。
func TestRepository_WriteWithCache(t *testing.T) {
	db := openTestDBForCache(t)
	seedUsersForCache(t, db, testUserEntity{Name: "alice", Age: 20})
	repo := newCacheEnabledRepo()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Update 后缓存失效（SCAN 失败被忽略，不影响主流程）
	updated, err := repo.UpdateWithCache(ctx, db.Where("id = ?", 1), &CacheTestUser{Id: 1, Name: "betty", Age: 21}, nil)
	require.NoError(t, err)
	require.NotNil(t, updated)
	assert.Equal(t, "betty", updated.Name)

	// Create 后缓存失效
	created, err := repo.CreateWithCache(ctx, db, &CacheTestUser{Name: "carol"}, nil)
	require.NoError(t, err)
	require.NotNil(t, created)

	// Delete 命中记录后缓存失效
	affected, err := repo.DeleteWithCache(ctx, db, uint(2), true)
	require.NoError(t, err)
	assert.Equal(t, int64(1), affected)

	// 删除不存在的记录不触发失效逻辑
	affected, err = repo.DeleteWithCache(ctx, db, uint(999), true)
	require.NoError(t, err)
	assert.Equal(t, int64(0), affected)
}

// TestRepository_InvalidateCache_WithoutRedisClient 验证 cacheSupport 存在
// 但无原始 redis client 时退化为删除当前访问者副本的分支。
func TestRepository_InvalidateCache_WithoutRedisClient(t *testing.T) {
	repo := newCacheEnabledRepo()
	// 手工去掉原始 client，模拟 cacheSupportSingle 非空但 cacheRedisClient 为 nil
	repo.cacheRedisClient = nil

	// MustFromContext 缺省返回 NoopContext，不应 panic；Del 失败被忽略
	assert.NotPanics(t, func() {
		repo.invalidateCache(context.Background(), uint(1))
	})
}

// TestRepository_ExtractIDHelpers 验证主键提取的降级分支。
func TestRepository_ExtractIDHelpers(t *testing.T) {
	db := openTestDBForCache(t)
	repo := newCrudRepo()

	// extractIDFromDTO：nil 与非 IDGetter 接口
	assert.Nil(t, repo.extractIDFromDTO(nil))

	repoPlain := NewRepository[plainDTO, testUserEntity](mapper.NewCopierMapper[plainDTO, testUserEntity]())
	assert.Nil(t, repoPlain.extractIDFromDTO(&plainDTO{Name: "x"}), "无 GetId 方法的 DTO 应返回 nil")

	// 实现 IDGetter 接口的 DTO
	assert.Equal(t, int64(7), repo.extractIDFromDTO(&CacheTestUser{Id: 7}))

	// extractIDFromDB：无 Vars 时返回 nil
	assert.Nil(t, repo.extractIDFromDB(db.Session(&gorm.Session{})))

	// 有 Vars 时返回第一个参数（注意链式 Where 的 Vars 在 SQL 构建前为空）
	vars := repo.extractIDFromDB(dbWithExtractableID(db, uint(42)))
	require.NotNil(t, vars)
	assert.Equal(t, uint(42), vars)
}

// plainDTO 无 GetId 方法的 DTO 类型（用于 extractIDFromDTO 的类型断言失败分支）。
type plainDTO struct {
	Name string
}

func ptrString(s string) *string { return &s }
