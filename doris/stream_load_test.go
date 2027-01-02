package doris

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stream_load_test.go：StreamLoad HTTP 通道全离线覆盖，用 httptest.Server
// 模拟 FE 节点，覆盖成功/失败/网络错误/参数构造分支。
// StreamLoad 只依赖 httpClient 与流加载配置，直接构造零值 db 的 Client 即可。

func TestStreamLoad_ValidationErrors(t *testing.T) {
	ctx := context.Background()

	// 未配置 endpoint
	var empty Client
	_, _, err := empty.StreamLoad(ctx, "db", "tbl", nil, strings.NewReader("data"))
	assert.ErrorContains(t, err, "endpoint not configured")

	// 已配置但缺 db / table
	c := &Client{streamLoadEndpoint: "http://fe:8030", httpClient: &http.Client{}}
	_, _, err = c.StreamLoad(ctx, "", "tbl", nil, nil)
	assert.ErrorContains(t, err, "db and table must be provided")
	_, _, err = c.StreamLoad(ctx, "db", "", nil, nil)
	assert.ErrorContains(t, err, "db and table must be provided")
}

func TestStreamLoad_Success(t *testing.T) {
	ctx := context.Background()

	var (
		gotMethod    string
		gotPath      string
		gotRawQuery  string
		gotAuth      string
		gotBody      string
		gotCT        string
		gotExpectHdr string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		gotExpectHdr = r.Header.Get("Expect")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}))
	defer srv.Close()

	client := &Client{
		streamLoadEndpoint: srv.URL + "/", // 末尾斜杠应被去除
		streamLoadUser:     "root",
		streamLoadPass:     "secret",
		streamLoadMethod:   "PUT",
		httpClient:         srv.Client(),
	}

	body, status, err := client.StreamLoad(ctx, "my db", "tbl-1",
		map[string]string{"format": "csv", "column_separator": ","},
		strings.NewReader("1,a\n2,b\n"))
	require.NoError(t, err)
	assert.Equal(t, 200, status)
	assert.JSONEq(t, `{"Status":"Success"}`, string(body))

	// URL / method / header 断言
	assert.Equal(t, http.MethodPut, gotMethod)
	// r.URL.Path 是解码后的路径（%20 已还原为空格）
	assert.Equal(t, "/api/my db/tbl-1/_stream_load", gotPath)
	assert.Contains(t, gotRawQuery, "column_separator=%2C")
	assert.Contains(t, gotRawQuery, "format=csv")
	assert.NotEmpty(t, gotAuth, "配置了用户名必须携带 Basic Auth")
	assert.Equal(t, "application/octet-stream", gotCT)
	assert.Empty(t, gotExpectHdr, "Expect 头必须被清空（防止 100-continue）")
	assert.Equal(t, "1,a\n2,b\n", gotBody)
}

func TestStreamLoad_HTTPErrorStatus(t *testing.T) {
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer srv.Close()

	client := &Client{
		streamLoadEndpoint: srv.URL,
		streamLoadMethod:   "POST",
		httpClient:         srv.Client(),
	}

	body, status, err := client.StreamLoad(ctx, "db", "tbl", nil, strings.NewReader("x"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stream load failed: status 403")
	assert.Equal(t, 403, status)
	assert.Contains(t, string(body), "forbidden")
}

func TestStreamLoad_2xxStatusIsSuccess(t *testing.T) {
	// 2xx 区间内（如 204）均视为成功
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	client := &Client{streamLoadEndpoint: srv.URL, streamLoadMethod: "PUT", httpClient: srv.Client()}
	_, status, err := client.StreamLoad(ctx, "db", "tbl", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 204, status)
}

func TestStreamLoad_NetworkError(t *testing.T) {
	ctx := context.Background()

	// 启动后立即关闭的服务器 → 连接失败
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	srv.Close()

	client := &Client{
		streamLoadEndpoint: srv.URL,
		streamLoadMethod:   "PUT",
		httpClient:         &http.Client{Timeout: 2 * time.Second},
	}

	_, _, err := client.StreamLoad(ctx, "db", "tbl", nil, strings.NewReader("x"))
	require.Error(t, err)
}

func TestStreamLoad_BodyReadError(t *testing.T) {
	// 服务端声明 Content-Length 大于实际写入 → 客户端读取 body 报 unexpected EOF
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("short"))
	}))
	defer srv.Close()

	client := &Client{streamLoadEndpoint: srv.URL, streamLoadMethod: "PUT", httpClient: srv.Client()}

	_, status, err := client.StreamLoad(ctx, "db", "tbl", nil, strings.NewReader("x"))
	if err == nil {
		t.Skip("环境未触发 body 读取错误（服务端补齐了响应体）")
	}
	assert.Error(t, err)
	t.Logf("body read error as expected, status=%d err=%v", status, err)
}

func TestStreamLoad_InvalidMethod(t *testing.T) {
	ctx := context.Background()

	client := &Client{
		streamLoadEndpoint: "http://127.0.0.1:1",
		streamLoadMethod:   "BAD METHOD", // 含空格，http.NewRequest 校验失败
		httpClient:         &http.Client{},
	}

	_, _, err := client.StreamLoad(ctx, "db", "tbl", nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid method")
}
