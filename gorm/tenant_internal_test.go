package gorm

import (
	"context"
	"reflect"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/glebarez/sqlite"
	"github.com/tx7do/go-crud/viewer"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// ─────────────────────────────────────────────────────────────────────────────
// tenant_enforce.go 内部函数的补充测试（区分于 gorm_test 包的行为测试）。
// ─────────────────────────────────────────────────────────────────────────────

// 三种列类型宽度的租户实体（覆盖 setTenantIDOnCreate 的类型 switch 分支）。
type tenantInternalEntity32 struct {
	ID       uint32 `gorm:"primaryKey"`
	TenantID uint32 `gorm:"column:tenant_id"`
}

type tenantInternalEntity64 struct {
	ID       uint32 `gorm:"primaryKey"`
	TenantID int64  `gorm:"column:tenant_id"`
}

type tenantInternalEntityU64 struct {
	ID       uint32 `gorm:"primaryKey"`
	TenantID uint64 `gorm:"column:tenant_id"`
}

// mustParseSchema 解析实体的 gorm schema。
func mustParseSchema(t *testing.T, dst any) *schema.Schema {
	t.Helper()
	sch, err := schema.Parse(dst, &sync.Map{}, schema.NamingStrategy{})
	require.NoError(t, err)
	return sch
}

// TestTenantScopeCallback_Guards 覆盖前置守卫分支：
// db/Statement/Schema 为 nil、实体无 tenant_id 列。
func TestTenantScopeCallback_Guards(t *testing.T) {
	db := testOpenRawDB(t)
	ctx := context.Background()

	// db 为 nil
	assert.NotPanics(t, func() { tenantScopeCallback(nil) })

	// Statement 为 nil（根 DB 未进入链式调用）
	assert.NotPanics(t, func() { tenantScopeCallback(db) })

	// Schema 为 nil
	tx := db.Session(&gorm.Session{Context: ctx})
	require.NotNil(t, tx)
	tx.Statement = &gorm.Statement{Context: ctx}
	assert.NotPanics(t, func() { tenantScopeCallback(tx) })

	// 实体无 tenant_id 列（opt-out 分支）
	tx2 := db.Session(&gorm.Session{Context: ctx, NewDB: true})
	tx2.Statement = &gorm.Statement{Context: ctx, Schema: mustParseSchema(t, &testUserEntity{})}
	assert.NotPanics(t, func() { tenantScopeCallback(tx2) })
	assert.NoError(t, tx2.Error)
}

// TestTenantScopeCallback_FailClosed 缺 ViewerContext 时 fail-closed 报错。
func TestTenantScopeCallback_FailClosed(t *testing.T) {
	db := testOpenRawDB(t)
	ctx := context.Background() // 无 viewer

	tx := db.Session(&gorm.Session{Context: ctx, NewDB: true})
	tx.Statement = &gorm.Statement{
		Context: ctx,
		Schema:  mustParseSchema(t, &tenantInternalEntity32{}),
		Table:   "tenant_internal_entity32s",
	}

	tenantScopeCallback(tx)
	require.Error(t, tx.Error, "缺 viewer 应 AddError 中止")
}

// TestTenantScopeCallback_PlatformPassThrough 平台视图放行（不注入谓词）。
func TestTenantScopeCallback_PlatformPassThrough(t *testing.T) {
	db := testOpenRawDB(t)
	ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 0})

	tx := db.Session(&gorm.Session{Context: ctx, NewDB: true})
	tx.Statement = &gorm.Statement{
		Context: ctx,
		Schema:  mustParseSchema(t, &tenantInternalEntity32{}),
		Table:   "tenant_internal_entity32s",
	}

	tenantScopeCallback(tx)
	assert.NoError(t, tx.Error)
	assert.Empty(t, tx.Statement.Clauses["WHERE"], "平台视图不应注入谓词")
}

// TestTenantScopeCallback_InjectsPredicate 租户视图注入 tenant_id 谓词。
func TestTenantScopeCallback_InjectsPredicate(t *testing.T) {
	db := testOpenRawDB(t)
	ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 42})

	tx := db.Session(&gorm.Session{Context: ctx, NewDB: true})
	tx.Statement = &gorm.Statement{
		Context: ctx,
		Schema:  mustParseSchema(t, &tenantInternalEntity32{}),
		Table:   "tenant_internal_entity32s",
		Clauses: map[string]clause.Clause{},
	}

	tenantScopeCallback(tx)
	require.NoError(t, tx.Error)
	wc, ok := tx.Statement.Clauses["WHERE"]
	require.True(t, ok, "租户视图应注入 WHERE 子句")
	assert.NotNil(t, wc.Expression)
}

// TestSetTenantIDOnCreate_Variants 覆盖 schema 为 nil、无 tenant_id 列、
// 缺 viewer、平台视图与三种列类型宽度的强制 set。
func TestSetTenantIDOnCreate_Variants(t *testing.T) {
	t.Run("nil schema", func(t *testing.T) {
		assert.NoError(t, setTenantIDOnCreate(context.Background(), nil, reflect.Value{}))
	})

	t.Run("实体无 tenant_id 列", func(t *testing.T) {
		ent := &testUserEntity{}
		sch := mustParseSchema(t, ent)
		assert.NoError(t, setTenantIDOnCreate(context.Background(), sch, reflect.ValueOf(ent).Elem()))
	})

	t.Run("缺 viewer fail-closed", func(t *testing.T) {
		ent := &tenantInternalEntity32{}
		sch := mustParseSchema(t, ent)
		err := setTenantIDOnCreate(context.Background(), sch, reflect.ValueOf(ent).Elem())
		require.Error(t, err)
	})

	t.Run("平台视图放行", func(t *testing.T) {
		ent := &tenantInternalEntity32{TenantID: 999}
		sch := mustParseSchema(t, ent)
		ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 0})
		assert.NoError(t, setTenantIDOnCreate(ctx, sch, reflect.ValueOf(ent).Elem()))
		assert.Equal(t, uint32(999), ent.TenantID, "平台视图不应改写既有租户值")
	})

	t.Run("uint32 租户列强制覆盖", func(t *testing.T) {
		ent := &tenantInternalEntity32{TenantID: 999}
		sch := mustParseSchema(t, ent)
		ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 5})
		require.NoError(t, setTenantIDOnCreate(ctx, sch, reflect.ValueOf(ent).Elem()))
		assert.Equal(t, uint32(5), ent.TenantID)
	})

	t.Run("int64 租户列强制覆盖", func(t *testing.T) {
		ent := &tenantInternalEntity64{}
		sch := mustParseSchema(t, ent)
		ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 1 << 40})
		require.NoError(t, setTenantIDOnCreate(ctx, sch, reflect.ValueOf(ent).Elem()))
		assert.Equal(t, int64(1)<<40, ent.TenantID)
	})

	t.Run("uint64 租户列强制覆盖", func(t *testing.T) {
		ent := &tenantInternalEntityU64{}
		sch := mustParseSchema(t, ent)
		ctx := viewer.WithContext(context.Background(), gormStubViewer{tenantID: 1 << 40})
		require.NoError(t, setTenantIDOnCreate(ctx, sch, reflect.ValueOf(ent).Elem()))
		assert.Equal(t, uint64(1)<<40, ent.TenantID)
	})
}

// TestSetTenantIDOnCreateBeforeHook_Guards 覆盖 hook 入口的 nil 守卫。
func TestSetTenantIDOnCreateBeforeHook_Guards(t *testing.T) {
	db := testOpenRawDB(t)

	// nil tx
	assert.NoError(t, SetTenantIDOnCreateBeforeHook(nil))

	// Statement 为 nil
	assert.NoError(t, SetTenantIDOnCreateBeforeHook(db))

	// Schema 为 nil
	tx := db.Session(&gorm.Session{NewDB: true})
	tx.Statement = &gorm.Statement{Context: context.Background()}
	assert.NoError(t, SetTenantIDOnCreateBeforeHook(tx))

	// 无 tenant_id 列的实体
	tx2 := db.Session(&gorm.Session{NewDB: true, Context: context.Background()})
	tx2.Statement = &gorm.Statement{
		Context:      context.Background(),
		Schema:       mustParseSchema(t, &testUserEntity{}),
		ReflectValue: reflect.ValueOf(&testUserEntity{}).Elem(),
	}
	assert.NoError(t, SetTenantIDOnCreateBeforeHook(tx2))
}

// TestRegisterTenantCallbacks_DuplicateNames 预注册同名回调，覆盖三类
// 注册失败的错误分支。
func TestRegisterTenantCallbacks_DuplicateNames(t *testing.T) {
	noop := func(*gorm.DB) {}

	t.Run("query 冲突", func(t *testing.T) {
		db := testOpenRawDB(t)
		require.NoError(t, db.Callback().Query().Register("tenant:query", noop))
		err := RegisterTenantCallbacks(db)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "register tenant query callback")
	})

	t.Run("update 冲突", func(t *testing.T) {
		db := testOpenRawDB(t)
		require.NoError(t, db.Callback().Update().Register("tenant:update", noop))
		err := RegisterTenantCallbacks(db)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "register tenant update callback")
	})

	t.Run("delete 冲突", func(t *testing.T) {
		db := testOpenRawDB(t)
		require.NoError(t, db.Callback().Delete().Register("tenant:delete", noop))
		err := RegisterTenantCallbacks(db)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "register tenant delete callback")
	})
}

// TestRegisterTenantCallbacks_OnFreshDB 新库上注册应成功。
func TestRegisterTenantCallbacks_OnFreshDB(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	assert.NoError(t, RegisterTenantCallbacks(db))
}
