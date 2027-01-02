package gorm

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/plugin/prometheus"
)

// newOptionTestClient 构造一个与 NewClient 初始状态一致的 Client，
// 用于逐个断言 Option 对私有字段的写入效果。
func newOptionTestClient() *Client {
	return &Client{
		ctx:     context.Background(),
		mixins:  make([]Mixin, 0),
		gormCfg: &gorm.Config{},
	}
}

// TestOptions_BasicFields 验证基础配置类 Option 均写入对应字段。
func TestOptions_BasicFields(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	ctx := context.WithValue(context.Background(), struct{}{}, "v")

	c := newOptionTestClient()
	for _, opt := range []Option{
		WithGormDB(db),
		WithDriverName("go_sqlite"),
		WithDSN(":memory:"),
		WithReplicaDsns([]string{"file:r1?mode=memory", "file:r2?mode=memory"}),
		WithEnableTrace(true),
		WithEnableMigrate(true),
		WithEnableMetrics(true),
		WithEnableDbResolver(true),
		WithContext(ctx),
		WithMaxIdleConns(3),
		WithMaxOpenConns(9),
		WithConnMaxLifetime(7 * time.Minute),
	} {
		require.NotNil(t, opt)
		opt(c)
	}

	assert.Same(t, db, c.DB)
	assert.Equal(t, "go_sqlite", c.driverName)
	assert.Equal(t, ":memory:", c.masterDSN)
	assert.Equal(t, []string{"file:r1?mode=memory", "file:r2?mode=memory"}, c.replicaDsns)
	assert.True(t, c.enableTrace)
	assert.True(t, c.enableMigrate)
	assert.True(t, c.enableMetrics)
	assert.True(t, c.enableDbResolver)
	assert.Same(t, ctx, c.ctx)

	require.NotNil(t, c.maxIdleConns)
	assert.Equal(t, 3, *c.maxIdleConns)
	require.NotNil(t, c.maxOpenConns)
	assert.Equal(t, 9, *c.maxOpenConns)
	require.NotNil(t, c.connMaxLifetime)
	assert.Equal(t, 7*time.Minute, *c.connMaxLifetime)
}

// TestOptions_GormConfig 验证 gorm 配置注入与 nil 忽略语义。
func TestOptions_GormConfig(t *testing.T) {
	c := newOptionTestClient()

	custom := &gorm.Config{Logger: logger.Discard}
	WithGormConfig(custom)(c)
	assert.Same(t, custom, c.gormCfg)

	// nil 配置应被忽略，保留原值
	WithGormConfig(nil)(c)
	assert.Same(t, custom, c.gormCfg)
}

// TestOptions_Loggers 验证 logger 类 Option 写入 gormCfg.Logger。
func TestOptions_Loggers(t *testing.T) {
	c := newOptionTestClient()

	WithLogger(nil)(c)
	gl, ok := c.gormCfg.Logger.(*gormLogger)
	require.True(t, ok, "WithLogger 应注入 *gormLogger")
	assert.Equal(t, logger.Warn, gl.cfg.LogLevel, "默认等级应为 Warn")

	WithLoggerLevel(nil, logger.Info)(c)
	gl, ok = c.gormCfg.Logger.(*gormLogger)
	require.True(t, ok)
	assert.Equal(t, logger.Info, gl.cfg.LogLevel)
}

// TestOptions_Mixins 验证 mixin 类 Option 追加顺序与数量。
func TestOptions_Mixins(t *testing.T) {
	c := newOptionTestClient()
	m1 := func(*gorm.DB) error { return nil }
	m2 := func(*gorm.DB) error { return nil }

	WithMixin(m1)(c)
	require.Len(t, c.mixins, 1)
	WithMixins(m2)(c)
	require.Len(t, c.mixins, 2)
}

// TestOptions_AutoMigrateMixin 验证 WithAutoMigrate 生成的 mixin 会在
// 执行时建表（mixin 在 NewClient 流程中运行）。
func TestOptions_AutoMigrateMixin(t *testing.T) {
	type optMigrateModel struct {
		ID   uint
		Name string
	}

	c := newOptionTestClient()
	WithAutoMigrate(&optMigrateModel{})(c)
	require.Len(t, c.mixins, 1)

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, c.mixins[0](db))
	assert.True(t, db.Migrator().HasTable(&optMigrateModel{}))
}

// TestOptions_GetMigrateModels 验证迁移模型注入函数。
func TestOptions_GetMigrateModels(t *testing.T) {
	c := newOptionTestClient()
	assert.Nil(t, c.getMigrateModels)

	fn := func() []any { return []any{&struct{ ID uint }{}} }
	WithGetMigrateModels(fn)(c)
	require.NotNil(t, c.getMigrateModels)
	assert.Len(t, c.getMigrateModels(), 1)
}

// TestOptions_Callbacks 验证 before/after 回调追加。
func TestOptions_Callbacks(t *testing.T) {
	c := newOptionTestClient()

	fn := func(*gorm.DB) error { return nil }
	WithBeforeOpen(fn)(c)
	WithBeforeOpen(fn)(c)
	WithAfterOpen(fn)(c)

	assert.Len(t, c.beforeOpen, 2)
	assert.Len(t, c.afterOpen, 1)
}

// TestOptions_Prometheus 验证 Prometheus 各配置字段的写入。
func TestOptions_Prometheus(t *testing.T) {
	c := newOptionTestClient()

	cfg := prometheus.Config{
		DBName:          "db-from-config",
		PushAddr:        "http://push:9091",
		HTTPServerPort:  8080,
		RefreshInterval: 5,
		PushUser:        "user",
		PushPassword:    "pass",
		StartServer:     true,
		Labels:          map[string]string{"env": "test"},
	}
	WithPrometheusConfig(cfg)(c)
	assert.Equal(t, "db-from-config", c.prometheusConfig.DBName)
	assert.Equal(t, "http://push:9091", c.prometheusConfig.PushAddr)
	assert.Equal(t, uint32(8080), c.prometheusConfig.HTTPServerPort)
	assert.Equal(t, uint32(5), c.prometheusConfig.RefreshInterval)
	assert.Equal(t, "user", c.prometheusConfig.PushUser)
	assert.Equal(t, "pass", c.prometheusConfig.PushPassword)
	assert.True(t, c.prometheusConfig.StartServer)
	assert.Equal(t, map[string]string{"env": "test"}, c.prometheusConfig.Labels)

	// 逐字段 setter
	c2 := newOptionTestClient()
	WithPrometheusDbName("db2")(c2)
	WithPrometheusPushAddr("push2")(c2)
	WithPrometheusHTTPServerPort(9090)(c2)
	WithPrometheusRefreshInterval(15)(c2)
	WithPrometheusPushAuth("u2", "p2")(c2)
	WithPrometheusStartServer(false)(c2)
	WithPrometheusLabels(map[string]string{"a": "b"})(c2)

	assert.Equal(t, "db2", c2.prometheusConfig.DBName)
	assert.Equal(t, "push2", c2.prometheusConfig.PushAddr)
	assert.Equal(t, uint32(9090), c2.prometheusConfig.HTTPServerPort)
	assert.Equal(t, uint32(15), c2.prometheusConfig.RefreshInterval)
	assert.Equal(t, "u2", c2.prometheusConfig.PushUser)
	assert.Equal(t, "p2", c2.prometheusConfig.PushPassword)
	assert.False(t, c2.prometheusConfig.StartServer)
	assert.Equal(t, map[string]string{"a": "b"}, c2.prometheusConfig.Labels)
}

// TestOptions_Tracing 验证 tracing 类 Option 追加 tracingOption。
func TestOptions_Tracing(t *testing.T) {
	c := newOptionTestClient()
	assert.Empty(t, c.tracingOption)

	WithTracingOptions()(c)
	assert.Empty(t, c.tracingOption, "空参调用不应追加 option")

	WithTracerProvider(otel.GetTracerProvider())(c)
	require.Len(t, c.tracingOption, 1)

	WithTracingAttributes()(c)
	require.Len(t, c.tracingOption, 2, "无属性时仍会追加一个 option")

	WithTracingDBSystem("sqlite")(c)
	require.Len(t, c.tracingOption, 3)

	WithTracingWithoutMetrics()(c)
	require.Len(t, c.tracingOption, 4)

	WithTracingWithoutServerAddress()(c)
	require.Len(t, c.tracingOption, 5)
}
