package gorm

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-utils/mapper"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"gorm.io/gorm"
)

// ─────────────────────────────────────────────────────────────────────────────
// repository.go 未覆盖 CRUD 方法的补充测试（sqlite 内存库）。
// 复用 repository_test.go 的 testUserEntity / seedUsers。
// ─────────────────────────────────────────────────────────────────────────────

func newCrudRepo() *Repository[CacheTestUser, testUserEntity] {
	return NewRepository[CacheTestUser, testUserEntity](mapper.NewCopierMapper[CacheTestUser, testUserEntity]())
}

func viewMask(paths ...string) *fieldmaskpb.FieldMask {
	// 直接构造 FieldMask（CacheTestUser 非原生 proto 消息，
	// 无法用 fieldmaskpb.New 做存在性校验）。
	return &fieldmaskpb.FieldMask{Paths: paths}
}

// dupPKModel 载入一条指定主键的记录，用于制造主键冲突错误。
func seedWithID(t *testing.T, db *gorm.DB, id uint, name string) {
	t.Helper()
	if err := db.Create(&testUserEntity{ID: id, Name: name}).Error; err != nil {
		t.Fatalf("seed id=%d failed: %v", id, err)
	}
}

// TestRepository_Only 验证 Only 是 Get 的别名。
func TestRepository_Only(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db, testUserEntity{Name: "alice", Age: 20})
	r := newCrudRepo()

	dto, err := r.Only(ctx, db, viewMask("name"))
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)

	// nil db
	_, err = r.Only(ctx, nil, nil)
	assert.Error(t, err)
}

// TestRepository_Create 验证 Create 的成功与错误分支。
func TestRepository_Create(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	dto, err := r.Create(ctx, db, &CacheTestUser{Name: "alice", Age: 20}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, int64(1), dto.Id, "创建后应回填主键")

	// nil db / nil dto
	_, err = r.Create(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.Create(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")

	// 主键冲突触发 create failed 分支
	seedWithID(t, db, 100, "dup")
	_, err = r.Create(ctx, db, &CacheTestUser{Id: 100, Name: "x"}, nil)
	assert.EqualError(t, err, "create failed")
}

// TestRepository_CreateX 验证 CreateX 及其 WithFilters 变体。
func TestRepository_CreateX(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	rows, err := r.CreateX(ctx, db, &CacheTestUser{Name: "alice", Age: 20}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// viewMask 指定插入字段
	rows, err = r.CreateX(ctx, db, &CacheTestUser{Name: "bob"}, viewMask("name"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 错误分支
	_, err = r.CreateX(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.CreateX(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")
	seedWithID(t, db, 100, "dup")
	_, err = r.CreateX(ctx, db, &CacheTestUser{Id: 100, Name: "x"}, nil)
	assert.EqualError(t, err, "create failed")
}

// TestRepository_CreateXWithFilters 验证带 selectors 的创建。
func TestRepository_CreateXWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("1 = 1") }}
	rows, err := r.CreateXWithFilters(ctx, db, sels, &CacheTestUser{Name: "alice"}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 错误分支
	_, err = r.CreateXWithFilters(ctx, nil, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.CreateXWithFilters(ctx, db, nil, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_BatchCreate 验证批量创建的成功、空列表与错误分支。
func TestRepository_BatchCreate(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	// 空列表直接返回
	res, err := r.BatchCreate(ctx, db, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, res)

	res, err = r.BatchCreate(ctx, db, []*CacheTestUser{}, nil)
	require.NoError(t, err)
	assert.Empty(t, res)

	// nil db
	_, err = r.BatchCreate(ctx, nil, []*CacheTestUser{{Name: "a"}}, nil)
	assert.EqualError(t, err, "db is nil")

	// 含 nil 元素应被跳过
	res, err = r.BatchCreate(ctx, db, []*CacheTestUser{nil, {Name: "alice"}}, nil)
	require.NoError(t, err)
	require.Len(t, res, 1)

	// viewMask 指定字段
	res, err = r.BatchCreate(ctx, db, []*CacheTestUser{{Name: "bob"}}, viewMask("name"))
	require.NoError(t, err)
	require.Len(t, res, 1)

	// 主键冲突触发 batch create failed
	seedWithID(t, db, 100, "dup")
	_, err = r.BatchCreate(ctx, db, []*CacheTestUser{{Name: "x"}, {Id: 100, Name: "clash"}}, nil)
	assert.EqualError(t, err, "batch create failed")
}

// TestRepository_UpdateZeroPK 验证主键为零时按调用方条件读回的分支。
func TestRepository_UpdateZeroPK(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db, testUserEntity{Name: "alice", Age: 20})
	r := newCrudRepo()

	// Id=0（零主键）：无法按主键读回，退回调用方 WHERE 条件读回。
	// 注意不能修改 WHERE 引用的列（name），否则旧条件读回会 miss。
	dto, err := r.Update(ctx, db.Where("name = ?", "alice"), &CacheTestUser{Age: 25}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)
	assert.Equal(t, 25, dto.Age)

	// 更新错误分支：删表后更新报错
	require.NoError(t, db.Migrator().DropTable(&testUserEntity{}))
	_, err = r.Update(ctx, db.Where("id = ?", 1), &CacheTestUser{Name: "x"}, nil)
	assert.EqualError(t, err, "update failed")

	// 错误分支：nil db / nil dto
	_, err = r.Update(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.Update(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpdateWithFilters 验证带 selectors 的更新。
func TestRepository_UpdateWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db, testUserEntity{Name: "alice", Age: 20})
	r := newCrudRepo()

	// 注意：UpdateWithFilters 用调用方条件（含过滤列）读回，不能修改
	// WHERE 引用的列（name），否则读回 miss（与 Update 的主键读回不同）。
	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("name = ?", "alice") }}
	dto, err := r.UpdateWithFilters(ctx, db, sels, &CacheTestUser{Id: 1, Age: 22}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "alice", dto.Name)
	assert.Equal(t, 22, dto.Age)

	// nil db / nil dto
	_, err = r.UpdateWithFilters(ctx, nil, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpdateWithFilters(ctx, db, nil, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpdateX 验证返回行数的更新及其 WithFilters 变体。
func TestRepository_UpdateX(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db,
		testUserEntity{Name: "alice", Age: 20},
		testUserEntity{Name: "bob", Age: 30},
	)
	r := newCrudRepo()

	rows, err := r.UpdateX(ctx, db.Where("name = ?", "alice"), &CacheTestUser{Name: "alice2", Age: 21}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// updateMask 指定字段
	rows, err = r.UpdateX(ctx, db.Where("name = ?", "alice2"), &CacheTestUser{Age: 25}, viewMask("age"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 错误分支
	_, err = r.UpdateX(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpdateX(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpdateXWithFilters 验证带 selectors、返回行数的更新。
func TestRepository_UpdateXWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db,
		testUserEntity{Name: "alice", Age: 20},
		testUserEntity{Name: "bob", Age: 20},
	)
	r := newCrudRepo()

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("age = ?", 20) }}
	rows, err := r.UpdateXWithFilters(ctx, db, sels, &CacheTestUser{Age: 33}, viewMask("age"))
	require.NoError(t, err)
	assert.Equal(t, int64(2), rows)

	// nil db / nil dto
	_, err = r.UpdateXWithFilters(ctx, nil, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpdateXWithFilters(ctx, db, nil, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_Upsert 验证 upsert：新记录插入、冲突更新（UpdateAll 与
// 指定列两种 OnConflict 分支）。
func TestRepository_Upsert(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	// 插入
	dto, err := r.Upsert(ctx, db, &CacheTestUser{Id: 1, Name: "alice", Age: 20}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)

	// 冲突更新（UpdateAll）
	dto, err = r.Upsert(ctx, db, &CacheTestUser{Id: 1, Name: "alice2", Age: 21}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)

	var ent testUserEntity
	require.NoError(t, db.First(&ent, 1).Error)
	assert.Equal(t, "alice2", ent.Name)
	assert.Equal(t, 21, ent.Age)

	// 冲突更新（仅指定列）
	dto, err = r.Upsert(ctx, db, &CacheTestUser{Id: 1, Name: "alice3"}, viewMask("name"))
	require.NoError(t, err)
	require.NotNil(t, dto)
	require.NoError(t, db.First(&ent, 1).Error)
	assert.Equal(t, "alice3", ent.Name)
	assert.Equal(t, 21, ent.Age, "未指定的列不应被修改")

	// 错误分支
	_, err = r.Upsert(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.Upsert(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpsertWithFilters 验证带 selectors 的 upsert。
func TestRepository_UpsertWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("1 = 1") }}

	dto, err := r.UpsertWithFilters(ctx, db, sels, &CacheTestUser{Id: 2, Name: "bob", Age: 30}, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)

	// 指定列冲突更新
	dto, err = r.UpsertWithFilters(ctx, db, nil, &CacheTestUser{Id: 2, Name: "bob2"}, viewMask("name"))
	require.NoError(t, err)
	require.NotNil(t, dto)

	var ent testUserEntity
	require.NoError(t, db.First(&ent, 2).Error)
	assert.Equal(t, "bob2", ent.Name)
	assert.Equal(t, 30, ent.Age)

	// 错误分支
	_, err = r.UpsertWithFilters(ctx, nil, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpsertWithFilters(ctx, db, nil, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpsertX 验证返回行数的 upsert 及其 WithFilters 变体。
func TestRepository_UpsertX(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	// 插入
	rows, err := r.UpsertX(ctx, db, &CacheTestUser{Id: 3, Name: "carol", Age: 40}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 冲突更新（UpdateAll）
	rows, err = r.UpsertX(ctx, db, &CacheTestUser{Id: 3, Name: "carol2", Age: 41}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 冲突更新（指定列）
	rows, err = r.UpsertX(ctx, db, &CacheTestUser{Id: 3, Name: "carol3"}, viewMask("name"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	var ent testUserEntity
	require.NoError(t, db.First(&ent, 3).Error)
	assert.Equal(t, "carol3", ent.Name)
	assert.Equal(t, 41, ent.Age)

	// 错误分支
	_, err = r.UpsertX(ctx, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpsertX(ctx, db, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_UpsertXWithFilters 验证带 selectors、返回行数的 upsert。
func TestRepository_UpsertXWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("1 = 1") }}

	rows, err := r.UpsertXWithFilters(ctx, db, sels, &CacheTestUser{Id: 4, Name: "dave", Age: 50}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	rows, err = r.UpsertXWithFilters(ctx, db, nil, &CacheTestUser{Id: 4, Name: "dave2"}, viewMask("name"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 错误分支
	_, err = r.UpsertXWithFilters(ctx, nil, nil, &CacheTestUser{}, nil)
	assert.EqualError(t, err, "db is nil")
	_, err = r.UpsertXWithFilters(ctx, db, nil, nil, nil)
	assert.EqualError(t, err, "dto is nil")
}

// TestRepository_Delete_Variants 验证硬删/软删分支与错误分支。
func TestRepository_Delete_Variants(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db,
		testUserEntity{Name: "alice", Age: 20},
		testUserEntity{Name: "bob", Age: 30},
	)
	r := newCrudRepo()

	// notSoftDelete=false（testUserEntity 无 DeletedAt，等同普通删除）
	rows, err := r.Delete(ctx, db.Where("name = ?", "alice"), false)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// notSoftDelete=true 走 Unscoped
	rows, err = r.Delete(ctx, db.Where("name = ?", "bob"), true)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 无条件删除触发 gorm 的 ErrMissingWhereClause，覆盖错误分支
	_, err = r.Delete(ctx, db, false)
	assert.EqualError(t, err, "delete failed")

	// nil db
	_, err = r.Delete(ctx, nil, false)
	assert.EqualError(t, err, "db is nil")

	// SoftDelete 委托 Delete(notSoftDelete=false)
	seedUsers(t, db, testUserEntity{Name: "carol", Age: 40})
	rows, err = r.SoftDelete(ctx, db.Where("name = ?", "carol"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)
}

// TestRepository_DeleteWithFilters 验证带 selectors 的删除。
func TestRepository_DeleteWithFilters(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db,
		testUserEntity{Name: "alice", Age: 20},
		testUserEntity{Name: "bob", Age: 20},
	)
	r := newCrudRepo()

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("age = ?", 20) }}
	rows, err := r.DeleteWithFilters(ctx, db, sels)
	require.NoError(t, err)
	assert.Equal(t, int64(2), rows)

	// nil db
	_, err = r.DeleteWithFilters(ctx, nil, nil)
	assert.EqualError(t, err, "db is nil")
}

// TestRepository_Exists 验证存在性检查及其 WithFilters 变体。
func TestRepository_Exists(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	seedUsers(t, db, testUserEntity{Name: "alice", Age: 20})
	r := newCrudRepo()

	ok, err := r.Exists(ctx, db.Where("name = ?", "alice"))
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = r.Exists(ctx, db.Where("name = ?", "nobody"))
	require.NoError(t, err)
	assert.False(t, ok)

	_, err = r.Exists(ctx, nil)
	assert.EqualError(t, err, "db is nil")

	sels := []func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("name = ?", "alice") }}
	ok, err = r.ExistsWithFilters(ctx, db, sels)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = r.ExistsWithFilters(ctx, db, nil)
	require.NoError(t, err)
	assert.True(t, ok, "无过滤条件时表非空应存在")

	ok, err = r.ExistsWithFilters(ctx, db,
		[]func(*gorm.DB) *gorm.DB{func(db *gorm.DB) *gorm.DB { return db.Where("name = ?", "nobody") }})
	require.NoError(t, err)
	assert.False(t, ok)

	_, err = r.ExistsWithFilters(ctx, nil, nil)
	assert.EqualError(t, err, "db is nil")
}

// TestRepository_Exists_QueryError 验证非 NotFound 错误的分支。
func TestRepository_Exists_QueryError(t *testing.T) {
	db := openTestDBForRepository(t)
	ctx := context.Background()
	r := newCrudRepo()

	// 删表后查询报非 NotFound 错误
	require.NoError(t, db.Migrator().DropTable(&testUserEntity{}))
	_, err := r.Exists(ctx, db)
	assert.EqualError(t, err, "exists query failed")
	_, err = r.ExistsWithFilters(ctx, db, nil)
	assert.EqualError(t, err, "exists query failed")
}

// TestPrimaryFieldValues 直接覆盖 nil statement 分支。
func TestPrimaryFieldValues(t *testing.T) {
	pks, ok := primaryFieldValues(nil, &testUserEntity{ID: 1})
	assert.False(t, ok)
	assert.Nil(t, pks)
}
