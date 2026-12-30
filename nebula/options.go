package nebula

import (
	"time"

	"github.com/tx7do/go-wind/log"
)

// DefaultHostAddress 本地默认服务地址。
const DefaultHostAddress = "127.0.0.1:9669"

type Option func(o *Client)

// WithHostAddresses 设置服务地址列表（多节点任选）。
func WithHostAddresses(addrs []string) Option {
	return func(o *Client) {
		if len(addrs) > 0 {
			o.hosts = append([]string(nil), addrs...)
		}
	}
}

// WithHost 设置单服务地址。
func WithHost(addr string) Option {
	return func(o *Client) {
		if addr != "" {
			o.hosts = []string{addr}
		}
	}
}

// WithUsername 设置用户名。
func WithUsername(username string) Option {
	return func(o *Client) {
		o.username = username
	}
}

// WithPassword 设置密码。
func WithPassword(password string) Option {
	return func(o *Client) {
		if password != "" {
			o.password = password
		}
	}
}

// WithSpace 设置工作图空间（space 生命周期由调用方管理）。
func WithSpace(space string) Option {
	return func(o *Client) {
		if space != "" {
			o.space = space
		}
	}
}

// WithTimeout 设置连接/读超时。
func WithTimeout(timeout time.Duration) Option {
	return func(o *Client) {
		if timeout > 0 {
			o.timeout = timeout
		}
	}
}

// WithMaxConnPoolSize 设置连接池上限。
func WithMaxConnPoolSize(n int) Option {
	return func(o *Client) {
		if n > 0 {
			o.maxConnPoolSize = n
		}
	}
}

// WithSessionExecutor 注入预构建的会话执行器（测试缝，cassandra 模式）。
// 仓库只依赖 sessionExecutor 接口，离线测试注入记录型替身。
func WithSessionExecutor(exec sessionExecutor) Option {
	return func(o *Client) {
		o.exec = exec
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
