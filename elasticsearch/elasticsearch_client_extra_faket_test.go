package elasticsearch

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-wind/log"
)

// 本文件补齐 faket 主套件遗留的错误分支：别名/设置/ILM/快照/Count/ClearScroll
// 的 API 失败、错误体解析失败与传输层失败路径，以及全部 With* 选项。

func TestIndexAdmin_ErrorBranches_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeESClient(t)

	// GetAlias：API 失败 -> ErrGetDocument；错误体解析失败 -> 解析错误；传输失败 -> 原始错误
	ft.enqueue(500, esErrorBody)
	_, err := c.GetAlias(ctx, "users-alias")
	assert.ErrorIs(t, err, ErrGetDocument)
	ft.enqueue(500, "not-json")
	_, err = c.GetAlias(ctx, "users-alias")
	assert.Error(t, err)
	ft.err = errors.New("dial fail")
	_, err = c.GetAlias(ctx, "users-alias")
	assert.Error(t, err)
	ft.err = nil

	// GetSettings
	ft.enqueue(500, esErrorBody)
	_, err = c.GetSettings(ctx, "users")
	assert.ErrorIs(t, err, ErrGetDocument)
	ft.enqueue(500, "not-json")
	_, err = c.GetSettings(ctx, "users")
	assert.Error(t, err)

	// PutSettings
	ft.enqueue(500, esErrorBody)
	assert.ErrorIs(t, c.PutSettings(ctx, "users", `{}`), ErrCreateIndex)
	ft.enqueue(500, "not-json")
	assert.Error(t, c.PutSettings(ctx, "users", `{}`))
	ft.err = errors.New("dial fail")
	assert.Error(t, c.PutSettings(ctx, "users", `{}`))
	ft.err = nil

	// GetILMPolicy
	ft.enqueue(500, esErrorBody)
	_, err = c.GetILMPolicy(ctx, "pol")
	assert.Error(t, err)
	ft.enqueue(500, "not-json")
	_, err = c.GetILMPolicy(ctx, "pol")
	assert.Error(t, err)
	ft.err = errors.New("dial fail")
	_, err = c.GetILMPolicy(ctx, "pol")
	assert.Error(t, err)
	ft.err = nil

	// Count：非空 index + API 失败
	ft.enqueue(500, esErrorBody)
	_, err = c.Count(ctx, "users", map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	assert.ErrorIs(t, err, ErrSearchDocument)
	ft.enqueue(500, "not-json")
	_, err = c.Count(ctx, "users", nil)
	assert.Error(t, err)
	ft.err = errors.New("dial fail")
	_, err = c.Count(ctx, "users", nil)
	assert.Error(t, err)
	ft.err = nil

	// ClearScroll：API 失败 + 传输失败（空 id 已在主套件覆盖）
	ft.enqueue(500, esErrorBody)
	assert.Error(t, c.ClearScroll(ctx, "scroll-1"))
	ft.err = errors.New("dial fail")
	assert.Error(t, c.ClearScroll(ctx, "scroll-1"))
	ft.err = nil

	// 传输失败覆盖若干 Do 系方法（只断言非 nil 错误透传）
	ft.err = errors.New("dial fail")
	_, err = c.GetSettings(ctx, "users")
	assert.Error(t, err)
	assert.Error(t, c.PutSettings(ctx, "users", `{}`))
	_, err = c.Count(ctx, "users", nil)
	assert.Error(t, err)
	ft.err = nil
}

func TestSnapshot_ErrorBranches_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeESClient(t)

	// GetSnapshotRepository
	ft.enqueue(500, esErrorBody)
	_, err := c.GetSnapshotRepository(ctx, "repo")
	assert.ErrorIs(t, err, ErrRequestFailed)
	ft.enqueue(500, "not-json")
	_, err = c.GetSnapshotRepository(ctx, "repo")
	assert.Error(t, err)

	// DeleteSnapshotRepository
	ft.enqueue(500, esErrorBody)
	assert.ErrorIs(t, c.DeleteSnapshotRepository(ctx, "repo"), ErrRequestFailed)
	ft.enqueue(500, "not-json")
	assert.Error(t, c.DeleteSnapshotRepository(ctx, "repo"))

	// GetSnapshot
	ft.enqueue(500, esErrorBody)
	_, err = c.GetSnapshot(ctx, "repo", "snap")
	assert.ErrorIs(t, err, ErrRequestFailed)
	ft.enqueue(500, "not-json")
	_, err = c.GetSnapshot(ctx, "repo", "snap")
	assert.Error(t, err)

	// DeleteSnapshot
	ft.enqueue(500, esErrorBody)
	assert.ErrorIs(t, c.DeleteSnapshot(ctx, "repo", "snap"), ErrRequestFailed)
	ft.enqueue(500, "not-json")
	assert.Error(t, c.DeleteSnapshot(ctx, "repo", "snap"))

	// 传输失败透传
	ft.err = errors.New("dial fail")
	_, err = c.GetSnapshotRepository(ctx, "repo")
	assert.Error(t, err)
	assert.Error(t, c.DeleteSnapshotRepository(ctx, "repo"))
	_, err = c.GetSnapshot(ctx, "repo", "snap")
	assert.Error(t, err)
	assert.Error(t, c.DeleteSnapshot(ctx, "repo", "snap"))
	assert.Error(t, c.CreateSnapshotRepository(ctx, "repo", `{}`))
	assert.Error(t, c.CreateSnapshot(ctx, "repo", "snap", `{}`))
	ft.err = nil
}

func TestAllOptions_Applied(t *testing.T) {
	ft := &fakeESTransport{}
	pool := func(conns []*elastictransport.Connection, sel elastictransport.Selector) elastictransport.ConnectionPool {
		cp, _ := elastictransport.NewConnectionPool(conns, sel)
		return cp
	}
	sel := fakeSelector{}
	hdr := http.Header{"X-Custom": []string{"v"}}

	// CloudID 与 Addresses 互斥（SDK 层校验），分两轮应用。
	c1, err := NewElasticsearchClient(
		WithUsername("admin"),
		WithPassword("secret"),
		WithEnableMetrics(true),
		WithEnableDebugLogger(true),
		WithEnableCompatibilityMode(true),
		WithDisableMetaHeader(true),
		WithDiscoverNodesOnStart(true),
		WithDiscoverNodesInterval(30*time.Second),
		WithDisableRetry(true),
		WithMaxRetries(2),
		WithCompressRequestBody(true),
		WithCompressRequestBodyLevel(1),
		WithPoolCompressor(true),
		WithCloudID("cloud-id"),
		WithAPIKey("api-key"),
		WithServiceToken("service-token"),
		WithCertificateFingerprint("fp"),
	)
	assert.Error(t, err, "仅 CloudID 无地址时 SDK 报错属预期")
	_ = c1

	c, err := NewElasticsearchClient(
		WithAddresses("http://fake.local:9200"),
		WithUsername("admin"),
		WithPassword("secret"),
		WithEnableMetrics(true),
		WithEnableDebugLogger(true),
		WithEnableCompatibilityMode(true),
		WithDisableMetaHeader(true),
		WithDiscoverNodesOnStart(true),
		WithDiscoverNodesInterval(30*time.Second),
		WithDisableRetry(true),
		WithMaxRetries(2),
		WithCompressRequestBody(true),
		WithCompressRequestBodyLevel(1),
		WithPoolCompressor(true),
		WithAPIKey("api-key"),
		WithServiceToken("service-token"),
		WithCertificateFingerprint("fp"),
		WithLogger(log.GetLogger()),
		WithTransport(ft),
		WithRetryOnStatus(429, 503),
		WithRetryBackoff(func(int) time.Duration { return time.Millisecond }),
		WithHeader(hdr),
		WithConnectionPoolFunc(pool),
		WithInterceptors(elastictransport.InterceptorFunc(func(next elastictransport.RoundTripFunc) elastictransport.RoundTripFunc {
			return next
		})),
		WithInstrumentation(nil),
		WithSelector(sel),
		WithAutoDrainBody(true),
		WithRetryOnError(func(*http.Request, error) bool { return false }),
	)
	require.NoError(t, err)
	require.NotNil(t, c)
	ft.enqueue(200, `{"version":{"number":"9.5.0"},"cluster_name":"t"}`)
	assert.True(t, c.CheckConnectStatus(), "全选项客户端仍应可经 fake transport 通信")

	// WithCACert 只能施加在 SDK 默认 transport 上（自定义 RoundTripper 不支持），
	// 且需要合法 PEM，测试内现生成自签证书验证 setter 本身。
	pem := mustSelfSignedCertPEM(t)
	c2, err := NewElasticsearchClient(
		WithAddresses("http://fake.local:9200"),
		WithCACert(pem),
	)
	require.NoError(t, err)
	require.NotNil(t, c2)
}

// mustSelfSignedCertPEM 生成一张自签证书的 PEM 编码，用于 CA 证书 setter 测试。
func mustSelfSignedCertPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

type fakeSelector struct{}

func (fakeSelector) Select(conns []*elastictransport.Connection) (*elastictransport.Connection, error) {
	if len(conns) == 0 {
		return nil, nil
	}
	return conns[0], nil
}

func TestPartialFailureError_Message(t *testing.T) {
	e := &PartialFailureError{Total: 3, Failed: 1, FailedIDs: []string{"a"}}
	msg := e.Error()
	assert.Contains(t, msg, "1/3")
	assert.Contains(t, msg, "a")
	assert.True(t, strings.Contains(msg, "bulk insert"))
}
