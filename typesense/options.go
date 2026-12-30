package typesense

import (
	"net/http"
	"time"

	"github.com/tx7do/go-wind/log"

	sdk "github.com/typesense/typesense-go/v4/typesense"
)

// DefaultHost 本地默认服务地址。
const DefaultHost = "http://127.0.0.1:8108"

type Option func(o *Client)

// WithHost 设置 Typesense 服务地址（含 scheme；单节点模式）。
func WithHost(host string) Option {
	return func(o *Client) {
		if host != "" {
			o.host = host
		}
	}
}

// WithNearestNode 设置就近节点地址（可选，服务端就近写入）。
func WithNearestNode(host string) Option {
	return func(o *Client) {
		o.nearestNode = host
	}
}

// WithNodes 设置多节点地址列表（集群模式；与 WithHost 互斥，优先 Nodes）。
// 空串节点被过滤。
func WithNodes(nodes []string) Option {
	return func(o *Client) {
		for _, n := range nodes {
			if n != "" {
				o.nodes = append(o.nodes, n)
			}
		}
	}
}

// WithAPIKey 设置 API Key。
func WithAPIKey(key string) Option {
	return func(o *Client) {
		o.apiKey = key
	}
}

// WithNumRetries 设置请求重试次数。
func WithNumRetries(n int) Option {
	return func(o *Client) {
		if n > 0 {
			o.numRetries = n
		}
	}
}

// WithRetryInterval 设置重试间隔。
func WithRetryInterval(d time.Duration) Option {
	return func(o *Client) {
		if d > 0 {
			o.retryInterval = d
		}
	}
}

// WithHealthcheckInterval 设置节点健康检查间隔。
func WithHealthcheckInterval(d time.Duration) Option {
	return func(o *Client) {
		if d > 0 {
			o.healthcheckIntval = d
		}
	}
}

// WithConnectionTimeout 设置连接超时。
func WithConnectionTimeout(d time.Duration) Option {
	return func(o *Client) {
		if d > 0 {
			o.connectionTimeout = d
		}
	}
}

// WithCustomHTTPClient 注入自定义 HTTP 客户端（代理/追踪用）。
func WithCustomHTTPClient(hc *http.Client) Option {
	return func(o *Client) {
		if hc != nil {
			o.httpClient = hc
		}
	}
}

// WithAPIClient 注入预构建的低层 API 客户端（测试缝）。
// SDK 高层封装（Collection/Documents 句柄）均经由该接口发请求，
// 注入伪造实现即可全离线运行（见 fakeclient_test.go）。
func WithAPIClient(apiClient sdk.APIClientInterface) Option {
	return func(o *Client) {
		o.apiClient = apiClient
	}
}

// WithLogger 设置全局日志器（go-wind log）。
func WithLogger(logger log.Logger) Option {
	return func(o *Client) {
		if logger != nil {
			log.SetLogger(logger)
		}
	}
}
