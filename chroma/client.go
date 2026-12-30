package chroma

import (
	"context"
	"fmt"
	"net/http"
	"time"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
)

// httpClient 类型别名（options.go 与 client.go 共用）。
type httpClient = http.Client

// defaultHTTPClient 构建带超时的默认 HTTP 客户端。
func defaultHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout}
}

// Client Chroma 客户端封装。
//
// SDK 的 Client / Collection 均为接口：本结构仅做参数组装与错误映射；
// 测试可通过 WithChromaClient 注入伪造实现（见 fakeclient_test.go）。
type Client struct {
	cli chroma.Client

	host       string
	apiKey     string
	tenant     string
	database   string
	httpClient *http.Client
}

// NewClient 创建 Chroma 客户端（lazy 连接）。
func NewClient(opts ...Option) (*Client, error) {
	c := &Client{
		host:     DefaultHost,
		tenant:   DefaultTenant,
		database: DefaultDatabase,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.cli != nil {
		return c, nil
	}
	if c.host == "" {
		return nil, fmt.Errorf("%w: host is empty", ErrInvalidRequest)
	}

	var sdkOpts []chroma.ClientOption
	sdkOpts = append(sdkOpts, chroma.WithBaseURL(c.host))
	if c.apiKey != "" {
		sdkOpts = append(sdkOpts, chroma.WithAuth(
			chroma.NewTokenAuthCredentialsProvider(c.apiKey, chroma.AuthorizationTokenHeader),
		))
	}
	if c.httpClient != nil {
		sdkOpts = append(sdkOpts, chroma.WithHTTPClient(c.httpClient))
	}

	cli, err := chroma.NewHTTPClient(sdkOpts...)
	if err != nil {
		return nil, wrapError(err, ErrRequestFailed)
	}
	c.cli = cli

	// 应用租户/数据库（Chroma 基础设施层隔离）
	if err := c.applyScope(context.Background()); err != nil {
		return nil, err
	}
	return c, nil
}

// applyScope 切换工作租户/数据库（显式配置时；默认租户/库无需切换）。
func (c *Client) applyScope(ctx context.Context) error {
	if c.tenant != "" && c.tenant != DefaultTenant {
		if err := c.cli.UseTenant(ctx, chroma.NewTenant(c.tenant)); err != nil {
			return wrapError(err, ErrRequestFailed)
		}
	}
	if c.database != "" && c.database != DefaultDatabase {
		if err := c.cli.UseDatabase(ctx, chroma.NewDatabase(c.database, chroma.NewTenant(c.tenant))); err != nil {
			return wrapError(err, ErrRequestFailed)
		}
	}
	return nil
}

// Close 释放资源（SDK 无长连接池需显式关闭；保持方法面一致）。
func (c *Client) Close() {}

// guardService 空客户端守卫。
func (c *Client) guardService() error {
	if c == nil || c.cli == nil {
		return ErrClientNotInitialized
	}
	return nil
}

// CheckConnect 探测服务健康（Heartbeat，3s 短超时）。
func (c *Client) CheckConnect() bool {
	if err := c.guardService(); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return c.cli.Heartbeat(ctx) == nil
}

// Version 返回服务端版本号。
func (c *Client) Version(ctx context.Context) (string, error) {
	if err := c.guardService(); err != nil {
		return "", err
	}
	ver, err := c.cli.GetVersion(ctx)
	if err != nil {
		return "", wrapError(err, ErrRequestFailed)
	}
	return ver, nil
}
