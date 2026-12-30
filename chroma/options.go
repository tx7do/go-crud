package chroma

import (
	"time"

	"github.com/tx7do/go-wind/log"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
)

// DefaultHost 本地默认服务地址。
const DefaultHost = "http://127.0.0.1:8000"

// DefaultDatabase / DefaultTenant Chroma 默认数据库与租户。
const (
	DefaultDatabase = "default_database"
	DefaultTenant   = "default_tenant"
)

type Option func(o *Client)

// WithHost 设置 Chroma 服务地址（含 scheme）。
func WithHost(host string) Option {
	return func(o *Client) {
		if host != "" {
			o.host = host
		}
	}
}

// WithAPIKey 设置 Bearer API Key（Chroma 云/鉴权代理场景）。
func WithAPIKey(key string) Option {
	return func(o *Client) {
		o.apiKey = key
	}
}

// WithTenant 设置工作租户（基础设施层隔离）。
func WithTenant(tenant string) Option {
	return func(o *Client) {
		if tenant != "" {
			o.tenant = tenant
		}
	}
}

// WithDatabase 设置工作数据库（基础设施层隔离）。
func WithDatabase(database string) Option {
	return func(o *Client) {
		if database != "" {
			o.database = database
		}
	}
}

// WithTimeout 设置连接超时（经自定义 HTTP 客户端生效）。
func WithTimeout(timeout time.Duration) Option {
	return func(o *Client) {
		if timeout > 0 {
			o.httpClient = defaultHTTPClient(timeout)
		}
	}
}

// WithHTTPClient 注入自定义 HTTP 客户端。
func WithHTTPClient(hc *httpClient) Option {
	return func(o *Client) {
		if hc != nil {
			o.httpClient = hc
		}
	}
}

// WithChromaClient 注入预构建的 SDK 客户端（测试缝）。
// chroma 的 Client / Collection 均为接口，注入伪造实现即可全离线运行
// （见 fakeclient_test.go）。
func WithChromaClient(cli chroma.Client) Option {
	return func(o *Client) {
		o.cli = cli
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
