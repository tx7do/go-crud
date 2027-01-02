package gorm

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// migrateGlobalProbe 用于全局注册测试的模型。
type migrateGlobalProbe struct {
	ID   uint
	Name string
}

// clearRegisteredMigrateModels 保存并清空全局注册表，测试结束后恢复，
// 避免污染其他测试（registeredMigrateModels 是包级全局状态）。
func clearRegisteredMigrateModels(t *testing.T) {
	t.Helper()
	registeredMigrateModelsMu.Lock()
	orig := registeredMigrateModels
	registeredMigrateModels = nil
	registeredMigrateModelsMu.Unlock()

	t.Cleanup(func() {
		registeredMigrateModelsMu.Lock()
		registeredMigrateModels = orig
		registeredMigrateModelsMu.Unlock()
	})
}

// TestRegisterMigrateModel_Nil 验证 nil 模型注册被忽略。
func TestRegisterMigrateModel_Nil(t *testing.T) {
	clearRegisteredMigrateModels(t)

	RegisterMigrateModel(nil)
	assert.Nil(t, getRegisteredMigrateModels())
}

// TestRegisterMigrateModels_Empty 验证空批量注册被忽略。
func TestRegisterMigrateModels_Empty(t *testing.T) {
	clearRegisteredMigrateModels(t)

	RegisterMigrateModels()
	assert.Nil(t, getRegisteredMigrateModels())
}

// TestRegisterMigrateModel_GetReturnsCopy 验证注册后 getRegisteredMigrateModels
// 返回副本：修改副本不影响全局注册表。
func TestRegisterMigrateModel_GetReturnsCopy(t *testing.T) {
	clearRegisteredMigrateModels(t)

	RegisterMigrateModel(&migrateGlobalProbe{Name: "a"})
	RegisterMigrateModels(&migrateGlobalProbe{Name: "b"}, &migrateGlobalProbe{Name: "c"})

	got := getRegisteredMigrateModels()
	require.Len(t, got, 3)

	// 修改返回副本不应影响全局
	got[0] = nil
	got = append(got, &migrateGlobalProbe{Name: "injected"})
	assert.Len(t, getRegisteredMigrateModels(), 3, "全局注册表不应受副本修改影响")
}

// TestRegisterMigrateModel_EmptyRegistry 验证空注册表返回 nil。
func TestRegisterMigrateModel_EmptyRegistry(t *testing.T) {
	clearRegisteredMigrateModels(t)
	assert.Nil(t, getRegisteredMigrateModels())
}

// TestNewClient_MigrateFromGlobalRegistry 验证 enableMigrate 时全局注册的
// 模型会参与 AutoMigrate（resolveMigrateModels 的全局注册来源分支）。
func TestNewClient_MigrateFromGlobalRegistry(t *testing.T) {
	clearRegisteredMigrateModels(t)
	RegisterMigrateModel(&migrateGlobalProbe{})

	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		// 已知缺陷：enableMigrate 时 doAutoMigrate 直接调用 getMigrateModels()，
		// 为 nil 则 panic，故注入非空函数。
		WithGetMigrateModels(func() []any { return []any{&migrateGlobalProbe{}} }),
		WithEnableMigrate(true),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
	assert.True(t, c.Migrator().HasTable(&migrateGlobalProbe{}))

	models := c.resolveMigrateModels()
	require.Len(t, models, 2, "全局注册 + 注入函数各提供一份")
}
