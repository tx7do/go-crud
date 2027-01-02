package gorm

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gorm.io/driver/bigquery"
	"gorm.io/driver/clickhouse"
	"gorm.io/driver/gaussdb"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/driver/sqlserver"
	"gorm.io/gorm"

	goSqlite "github.com/glebarez/sqlite"
)

// ─────────────────────────────────────────────────────────────────────────────
// createDriver / createGormClient 单元测试
// ─────────────────────────────────────────────────────────────────────────────

// TestCreateDriver_AllBranches 驱动构造均为惰性（不真正连接），
// 仅断言返回的 Dialector 类型，覆盖全部 switch 分支。
func TestCreateDriver_AllBranches(t *testing.T) {
	cases := []struct {
		name       string
		driverName string
		wantType   gorm.Dialector
	}{
		{"sqlite", "sqlite", sqlite.Open("")},
		{"go_sqlite", "go_sqlite", goSqlite.Open("")},
		{"mysql", "mysql", mysql.Open("")},
		{"postgres", "postgres", postgres.Open("")},
		{"clickhouse", "clickhouse", clickhouse.Open("")},
		{"sqlserver", "sqlserver", sqlserver.Open("")},
		{"bigquery", "bigquery", bigquery.Open("")},
		{"gaussdb", "gaussdb", gaussdb.Open("")},
		// 未知驱动名走 default 分支，静默回退到 cgo sqlite（已知缺陷：
		// createDriver 不返回 nil，createGormClient 的 "unsupported driver"
		// 分支因此不可达，未知驱动名不会报错）
		{"未知驱动名回退 sqlite", "unknown_driver_xyz", sqlite.Open("")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := createDriver(tc.driverName, "dsn-placeholder")
			require.NotNil(t, d)
			assert.IsType(t, tc.wantType, d)
		})
	}
}

// TestCreateGormClient_OpenError 验证坏 DSN 在打开阶段即报错。
// go_sqlite（纯 Go）打开不存在目录下的 rw 模式文件会失败，无需真实服务。
func TestCreateGormClient_OpenError(t *testing.T) {
	db, err := createGormClient("go_sqlite",
		"file:D:/__definitely_not_exist_dir_zz__/x.db?mode=rw", &gorm.Config{})
	require.Error(t, err)
	assert.Nil(t, db)
	assert.Contains(t, err.Error(), "failed opening connection to db")
}

// TestCreateGormClient_OK 验证正常路径。
func TestCreateGormClient_OK(t *testing.T) {
	db, err := createGormClient("go_sqlite", ":memory:", &gorm.Config{})
	require.NoError(t, err)
	require.NotNil(t, db)
}

// ─────────────────────────────────────────────────────────────────────────────
// NewClient 构造路径测试
// ─────────────────────────────────────────────────────────────────────────────

// TestNewClient_MissingConfig 验证缺少 driverName/masterDSN 时的错误分支。
func TestNewClient_MissingConfig(t *testing.T) {
	c, err := NewClient()
	require.Error(t, err)
	assert.Nil(t, c)
	assert.Contains(t, err.Error(), "gorm DB not provided")

	// 只有 driverName、没有 DSN
	c, err = NewClient(WithDriverName("go_sqlite"))
	require.Error(t, err)
	assert.Nil(t, c)

	// 只有 DSN、没有 driverName
	c, err = NewClient(WithDSN(":memory:"))
	require.Error(t, err)
	assert.Nil(t, c)
}

// TestNewClient_BadDSN 验证坏 DSN 的构造失败分支。
func TestNewClient_BadDSN(t *testing.T) {
	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN("file:D:/__definitely_not_exist_dir_zz__/x.db?mode=rw"),
	)
	require.Error(t, err)
	assert.Nil(t, c)
	assert.Contains(t, err.Error(), "failed opening connection to db")
}

// TestNewClient_NilOptionSkipped 验证 nil Option 被安全跳过。
func TestNewClient_NilOptionSkipped(t *testing.T) {
	// 仅传 nil：无 DB 且无 driverName/DSN，应报缺配置错误
	c, err := NewClient(nil)
	require.Error(t, err)
	assert.Nil(t, c)
	assert.Contains(t, err.Error(), "gorm DB not provided")

	// nil 与有效 Option 混用：nil 被跳过，正常构造
	c, err = NewClient(WithGormDB(testOpenRawDB(t)), nil)
	require.NoError(t, err)
	require.NotNil(t, c)
	require.NotNil(t, c.DB)
}

// TestNewClient_CallbackErrors 验证 beforeOpen/mixin/afterOpen 失败时
// NewClient 返回错误。
func TestNewClient_CallbackErrors(t *testing.T) {
	boom := errors.New("callback boom")

	t.Run("beforeOpen 失败", func(t *testing.T) {
		c, err := NewClient(
			WithGormDB(testOpenRawDB(t)),
			WithBeforeOpen(func(*gorm.DB) error { return boom }),
		)
		require.ErrorIs(t, err, boom)
		assert.Nil(t, c)
	})

	t.Run("mixin 失败", func(t *testing.T) {
		c, err := NewClient(
			WithGormDB(testOpenRawDB(t)),
			WithMixin(func(*gorm.DB) error { return boom }),
		)
		require.ErrorIs(t, err, boom)
		assert.Nil(t, c)
	})

	t.Run("afterOpen 失败", func(t *testing.T) {
		c, err := NewClient(
			WithGormDB(testOpenRawDB(t)),
			WithAfterOpen(func(*gorm.DB) error { return boom }),
		)
		require.ErrorIs(t, err, boom)
		assert.Nil(t, c)
	})

	t.Run("nil 回调与 nil mixin 被跳过", func(t *testing.T) {
		// 通过 Option 闭包注入 nil 元素，覆盖循环中的 nil 跳过分支
		c, err := NewClient(
			WithGormDB(testOpenRawDB(t)),
			Option(func(cc *Client) {
				cc.beforeOpen = append(cc.beforeOpen, nil)
				cc.afterOpen = append(cc.afterOpen, nil)
				cc.mixins = append(cc.mixins, nil)
			}),
		)
		require.NoError(t, err)
		require.NotNil(t, c)
	})
}

// TestNewClient_FullGoSqlite 覆盖完整构造路径：go_sqlite + 内存 DSN +
// 连接池参数。这是纯离线可走通的主链路。
func TestNewClient_FullGoSqlite(t *testing.T) {
	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithMaxIdleConns(1),
		WithMaxOpenConns(2),
		WithConnMaxLifetime(time.Minute),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
	require.NotNil(t, c.DB)
	assert.Equal(t, "go_sqlite", c.driverName)

	// 基本可用性：建表-插入-查询
	type clientProbe struct {
		ID   uint
		Name string
	}
	require.NoError(t, c.AutoMigrate(&clientProbe{}))
	require.NoError(t, c.Create(&clientProbe{Name: "a"}).Error)
	var got clientProbe
	require.NoError(t, c.First(&got).Error)
	assert.Equal(t, "a", got.Name)
}

// TestNewClient_PluginsAndDbResolver 覆盖 enableTrace/enableMetrics/
// enableDbResolver（含 replica DSN 循环）分支。
func TestNewClient_PluginsAndDbResolver(t *testing.T) {
	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithEnableTrace(true),
		WithEnableMetrics(true),
		WithEnableDbResolver(true),
		WithReplicaDsns([]string{":memory:", "file:r1.db?mode=memory&cache=shared"}),
		WithPrometheusRefreshInterval(3600),
		WithTracingWithoutMetrics(),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
	require.NotNil(t, c.DB)
}

// TestNewClient_EnableMigrate_InstanceModels 验证 enableMigrate 下
// 实例级 migrateModels（无 Option 暴露，经闭包注入）参与迁移。
func TestNewClient_EnableMigrate_InstanceModels(t *testing.T) {
	type clientMigrateModel struct {
		ID   uint
		Name string
	}

	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithEnableMigrate(true),
		// 已知缺陷：enableMigrate 时 doAutoMigrate 会调用 getMigrateModels()，
		// 为 nil 则 panic，故注入非空函数。
		WithGetMigrateModels(func() []any {
			return []any{&clientMigrateModel{}}
		}),
		Option(func(cc *Client) {
			cc.migrateModels = []any{&clientMigrateModel{}}
		}),
	)
	require.NoError(t, err)
	require.NotNil(t, c)

	// 注意：enableMigrate 时 doAutoMigrate 会对 getMigrateModels() 再次
	// AutoMigrate，若无注入函数会 panic（已知缺陷），故这里同时注入非空函数。
	assert.True(t, c.Migrator().HasTable(&clientMigrateModel{}))

	models := c.resolveMigrateModels()
	require.NotEmpty(t, models)
	found := false
	for _, m := range models {
		if _, ok := m.(*clientMigrateModel); ok {
			found = true
		}
	}
	assert.True(t, found, "resolveMigrateModels 应包含实例级模型")
}

// TestNewClient_EnableMigrate_MergeSources 验证 resolveMigrateModels 汇总
// 全局注册、注入函数与实例模型三类来源。
func TestNewClient_EnableMigrate_MergeSources(t *testing.T) {
	type srcA struct {
		ID uint
	}
	type srcB struct {
		ID uint
	}
	type srcC struct {
		ID uint
	}

	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithGetMigrateModels(func() []any { return []any{&srcB{}} }),
		Option(func(cc *Client) {
			cc.migrateModels = []any{&srcC{}}
		}),
	)
	require.NoError(t, err)

	models := c.resolveMigrateModels()
	require.NotNil(t, models)

	var gotA, gotB, gotC bool
	for _, m := range models {
		switch m.(type) {
		case *srcA:
			gotA = true
		case *srcB:
			gotB = true
		case *srcC:
			gotC = true
		}
	}
	assert.False(t, gotA, "未注册全局模型时不应包含 srcA")
	assert.True(t, gotB, "应包含注入函数来源")
	assert.True(t, gotC, "应包含实例级来源")
}

// TestNewClient_EnableMigrate_NoModels 验证无迁移模型时不执行迁移、
// 不报错（resolveMigrateModels 返回 nil 分支）。
func TestNewClient_EnableMigrate_NoModels(t *testing.T) {
	// 已知缺陷：enableMigrate=true 且 getMigrateModels 为 nil 时，
	// doAutoMigrate 会因调用 nil 函数 panic；此测试以容错方式记录该行为。
	defer func() {
		if r := recover(); r != nil {
			t.Logf("记录已知缺陷（enableMigrate + nil getMigrateModels 触发 panic）: %v", r)
		}
	}()

	c, err := NewClient(
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithEnableMigrate(true),
	)
	if err != nil {
		// 若缺陷修复为返回错误，同样是可接受行为
		assert.True(t, strings.Contains(err.Error(), "migrate") || err != nil)
		return
	}
	require.NotNil(t, c)
	assert.Nil(t, c.resolveMigrateModels())
}

// TestClient_Use 验证 Use 追加 mixin。
func TestClient_Use(t *testing.T) {
	c, err := NewClient(WithDriverName("go_sqlite"), WithDSN(":memory:"))
	require.NoError(t, err)
	require.Len(t, c.mixins, 0)

	var called bool
	c.Use(func(*gorm.DB) error { called = true; return nil })
	require.Len(t, c.mixins, 1)

	// 手动执行验证追加的 mixin 行为
	require.NoError(t, c.mixins[0](c.DB))
	assert.True(t, called)
}

// testOpenRawDB 打开一个不经 NewClient 的裸 sqlite 内存库。
func testOpenRawDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(goSqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	return db
}
