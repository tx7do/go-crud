package mongodb

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-wind/log"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongoV2 "go.mongodb.org/mongo-driver/v2/mongo"
	optionsV2 "go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/tx7do/go-crud/vector"
)

// 本文件为离线单元测试：mongo-driver v2 的 mongo.Connect 是惰性连接（不拨号），
// 因此 NewClient / Option 应用 / Close 均可离线执行。
// 所有会真正发网络请求的包装方法仅测试「客户端未初始化」守卫分支。

// TestNewClient_AllOptionsOffline 逐一应用全部 Option，验证其对 Client 的影响。
func TestNewClient_AllOptionsOffline(t *testing.T) {
	bsonOpts := optionsV2.BSONOptions{}
	c, err := NewClient(
		WithURI("mongodb://user:pass@localhost:27017/mydb?authSource=admin"),
		WithDatabase("app_db"),
		WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		WithTimeout(3*time.Second),
		WithConnectTimeout(5*time.Second),
		WithServerSelectionTimeout(6*time.Second),
		WithHeartbeatInterval(11*time.Second),
		WithLocalThreshold(12*time.Second),
		WithMaxConnIdleTime(13*time.Second),
		WithCredentials("admin", "secret"),
		WithBSONOptions(&bsonOpts),
		WithLogger(log.GetLogger()),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
	defer c.Close()

	// WithDatabase 仅设置字段，不追加 driver option
	assert.Equal(t, "app_db", c.database)

	// 10 个追加型 option：URI/TLS/Timeout/ConnectTimeout/ServerSelection/
	// Heartbeat/LocalThreshold/MaxConnIdleTime/Credentials/BSONOptions
	assert.Len(t, c.options, 10)

	// 缺省超时时间（注意：WithTimeout 只写 driver option，不修改 c.timeout，见已知问题记录）
	assert.Equal(t, 10*time.Second, c.timeout)

	// 合并后校验各 driver option 确实生效
	merged := optionsV2.MergeClientOptions(c.options...)
	require.NotNil(t, merged)
	assert.NotNil(t, merged.TLSConfig)
	assert.Equal(t, 5*time.Second, *merged.ConnectTimeout)
	assert.Equal(t, 6*time.Second, *merged.ServerSelectionTimeout)
	assert.Equal(t, 11*time.Second, *merged.HeartbeatInterval)
	assert.Equal(t, 12*time.Second, *merged.LocalThreshold)
	assert.Equal(t, 13*time.Second, *merged.MaxConnIdleTime)
	require.NotNil(t, merged.Auth)
	assert.Equal(t, "admin", merged.Auth.Username)
	assert.True(t, merged.Auth.PasswordSet)
	assert.Equal(t, "secret", merged.Auth.Password)
	assert.NotNil(t, merged.BSONOptions)
}

// TestNewClient_CredentialsEmpty 用户名或密码为空时不应追加认证 option。
func TestNewClient_CredentialsEmpty(t *testing.T) {
	for _, tc := range []struct{ user, pass string }{
		{"", ""},
		{"user", ""},
		{"", "pass"},
	} {
		c, err := NewClient(WithCredentials(tc.user, tc.pass))
		require.NoError(t, err)
		assert.Empty(t, c.options, "user=%q pass=%q 不应追加 option", tc.user, tc.pass)
		c.Close()
	}
}

// TestNewClient_BadURI 非法 URI 应在 Connect 阶段返回错误。
func TestNewClient_BadURI(t *testing.T) {
	c, err := NewClient(WithURI("://not-a-mongo-uri"))
	assert.Nil(t, c)
	assert.ErrorContains(t, err, "error parsing uri")

	// 空选项列表：默认惰性连接也应成功（不拨号）
	c2, err := NewClient()
	require.NoError(t, err)
	assert.NotNil(t, c2.cli)
	c2.Close()
}

// TestClient_Close_NilSafe 未初始化客户端 Close 不应 panic。
func TestClient_Close_NilSafe(t *testing.T) {
	c := &Client{}
	assert.NotPanics(t, func() { c.Close() })
	assert.Nil(t, c.cli)
}

// TestClient_Close_LazyClient 惰性客户端 Disconnect 不拨号，可离线执行；
// 二次 Close 走 nil 分支；Close 后 CheckConnect 走未初始化分支返回 false。
func TestClient_Close_LazyClient(t *testing.T) {
	c, err := NewClient(WithURI("mongodb://localhost:27017/test"))
	require.NoError(t, err)

	assert.NotPanics(t, func() { c.Close() })
	assert.Nil(t, c.cli, "Close 后 cli 应置空")

	// 二次 Close：nil 分支
	assert.NotPanics(t, func() { c.Close() })

	// Close 后 CheckConnect：未初始化分支
	assert.False(t, c.CheckConnect())
}

// TestClient_CheckConnect_NilCli 未初始化客户端返回 false 且不 panic。
func TestClient_CheckConnect_NilCli(t *testing.T) {
	c := &Client{}
	assert.False(t, c.CheckConnect())
}

// TestClient_Guards_NilCli 各包装方法在 cli 为 nil 时应返回
// mongoV2.ErrClientDisconnected，且不得触碰网络。
func TestClient_Guards_NilCli(t *testing.T) {
	ctx := context.Background()
	c := &Client{}
	filterDoc := bson.M{"a": 1}

	t.Run("FindOne", func(t *testing.T) {
		assert.ErrorIs(t, c.FindOne(ctx, "coll", filterDoc, &struct{}{}), mongoV2.ErrClientDisconnected)
	})
	t.Run("Find", func(t *testing.T) {
		assert.ErrorIs(t, c.Find(ctx, "coll", filterDoc, &[]bson.M{}), mongoV2.ErrClientDisconnected)
	})
	t.Run("Aggregate", func(t *testing.T) {
		assert.ErrorIs(t, c.Aggregate(ctx, "coll", []any{}, &[]bson.M{}), mongoV2.ErrClientDisconnected)
	})
	t.Run("InsertOne", func(t *testing.T) {
		res, err := c.InsertOne(ctx, "coll", bson.M{"a": 1})
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("InsertMany", func(t *testing.T) {
		res, err := c.InsertMany(ctx, "coll", []any{bson.M{"a": 1}})
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("UpdateOne", func(t *testing.T) {
		res, err := c.UpdateOne(ctx, "coll", filterDoc, bson.M{"$set": bson.M{"a": 2}})
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("UpdateMany", func(t *testing.T) {
		res, err := c.UpdateMany(ctx, "coll", filterDoc, bson.M{"$set": bson.M{"a": 2}})
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("FindOneAndUpdate", func(t *testing.T) {
		assert.ErrorIs(t, c.FindOneAndUpdate(ctx, "coll", filterDoc, bson.M{"$set": bson.M{"a": 2}}, &struct{}{}),
			mongoV2.ErrClientDisconnected)
	})
	t.Run("DeleteOne", func(t *testing.T) {
		res, err := c.DeleteOne(ctx, "coll", filterDoc)
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("DeleteMany", func(t *testing.T) {
		res, err := c.DeleteMany(ctx, "coll", filterDoc)
		assert.Nil(t, res)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("Count", func(t *testing.T) {
		n, err := c.Count(ctx, "coll", filterDoc)
		assert.Zero(t, n)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("Exist", func(t *testing.T) {
		ok, err := c.Exist(ctx, "coll", filterDoc)
		assert.False(t, ok)
		assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	})
	t.Run("CreateVectorSearchIndex", func(t *testing.T) {
		assert.ErrorIs(t, c.CreateVectorSearchIndex(ctx, "coll", "idx", "vec", 3, vector.MetricCosine),
			mongoV2.ErrClientDisconnected)
	})
	t.Run("DropVectorSearchIndex", func(t *testing.T) {
		assert.ErrorIs(t, c.DropVectorSearchIndex(ctx, "coll", "idx"), mongoV2.ErrClientDisconnected)
	})
}
