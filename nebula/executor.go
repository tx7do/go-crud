package nebula

import (
	"context"
	"fmt"
	"strings"
	"time"

	nebula "github.com/vesoft-inc/nebula-go/v3"
)

// sessionExecutor 仓库对底层会话的操作面抽象。
//
// nebula.Session 是具体类型无法替身（cassandra 模式），仓库只依赖本接口：
// *Client 是默认实现，离线测试注入记录型替身（见 fakeexecutor_test.go）。
// params 为 nGQL 参数化绑定（$name）；nil 表示无参语句。
type sessionExecutor interface {
	Execute(ctx context.Context, stmt string, params map[string]any) (*nebula.ResultSet, error)
}

// 编译期断言：*Client 满足仓库的会话操作面。
var _ sessionExecutor = (*Client)(nil)

// Client NebulaGraph 客户端封装（连接池 + 单会话 + 工作空间）。
type Client struct {
	pool            *nebula.ConnectionPool
	exec            sessionExecutor
	space           string
	hosts           []string
	username        string
	password        string
	timeout         time.Duration
	maxConnPoolSize int

	// tagSchemas 记录已创建的 tag（首次写入自动 CREATE TAG IF NOT EXISTS）
	createdTags map[string]bool
}

// NewClient 创建 NebulaGraph 客户端（立即建立连接池与工作会话——
// nebula 驱动的 pool.Init 为阻塞拨号，与 milvus 模块同语义）。
func NewClient(opts ...Option) (*Client, error) {
	c := &Client{
		hosts:           []string{DefaultHostAddress},
		username:        "root",
		password:        "nebula",
		timeout:         5 * time.Second,
		maxConnPoolSize: 10,
		createdTags:     make(map[string]bool),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.exec != nil {
		return c, nil
	}
	if len(c.hosts) == 0 {
		return nil, fmt.Errorf("%w: hosts are empty", ErrInvalidRequest)
	}
	if c.space == "" {
		return nil, fmt.Errorf("%w: space is empty", ErrInvalidRequest)
	}

	addrs := make([]nebula.HostAddress, 0, len(c.hosts))
	for _, h := range c.hosts {
		host, port, err := splitHostPort(h)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		addrs = append(addrs, nebula.HostAddress{Host: host, Port: port})
	}

	pool, err := nebula.NewConnectionPool(addrs, nebula.PoolConfig{
		TimeOut:         c.timeout,
		IdleTime:        5 * time.Minute,
		MaxConnPoolSize: c.maxConnPoolSize,
		MinConnPoolSize: 1,
	}, noopLogger{})
	if err != nil {
		return nil, wrapError(err, ErrRequestFailed)
	}
	c.pool = pool

	if err := c.useSpace(context.Background()); err != nil {
		pool.Close()
		return nil, err
	}
	return c, nil
}

// noopLogger SDK 日志静默实现（go-wind log 为全局 logger，此处不桥接）。
type noopLogger struct{}

func (noopLogger) Info(string)  {}
func (noopLogger) Warn(string)  {}
func (noopLogger) Error(string) {}
func (noopLogger) Fatal(string) {}

// useSpace 切换工作图空间。
func (c *Client) useSpace(ctx context.Context) error {
	if c.space == "" || c.pool == nil {
		return nil
	}
	session, err := c.pool.GetSession(c.username, c.password)
	if err != nil {
		return wrapError(err, ErrRequestFailed)
	}
	defer session.Release()
	rs, err := session.ExecuteWithParameter(fmt.Sprintf("USE %s;", QuoteIdent(c.space)), nil)
	if err != nil {
		return wrapError(err, ErrRequestFailed)
	}
	if !rs.IsSucceed() {
		return wrapError(fmt.Errorf("%s", rs.GetErrorMsg()), ErrIndexNotFound)
	}
	return nil
}

// execute sessionExecutor 默认实现：从连接池取会话执行 nGQL。
func (c *Client) Execute(ctx context.Context, stmt string, params map[string]any) (*nebula.ResultSet, error) {
	if c == nil || c.pool == nil {
		return nil, ErrClientNotInitialized
	}
	session, err := c.pool.GetSession(c.username, c.password)
	if err != nil {
		return nil, wrapError(err, ErrRequestFailed)
	}
	defer session.Release()

	// 工作空间切换：每次执行前置 USE（会话级隔离）
	if c.space != "" {
		useRS, err := session.ExecuteWithParameter(fmt.Sprintf("USE %s;", QuoteIdent(c.space)), nil)
		if err != nil {
			return nil, wrapError(err, ErrRequestFailed)
		}
		if useRS != nil && !useRS.IsSucceed() {
			return nil, wrapError(fmt.Errorf("%s", useRS.GetErrorMsg()), ErrIndexNotFound)
		}
	}

	rs, err := session.ExecuteWithParameter(stmt, params)
	if err != nil {
		return nil, wrapError(err, ErrRequestFailed)
	}
	if !rs.IsSucceed() {
		return nil, wrapError(fmt.Errorf("%s", rs.GetErrorMsg()), ErrRequestFailed)
	}
	return rs, nil
}

// Close 释放连接池。
func (c *Client) Close() {
	if c == nil || c.pool == nil {
		return
	}
	c.pool.Close()
}

// guardService 空客户端守卫。
func (c *Client) guardService() error {
	if c == nil || (c.pool == nil && c.exec == nil) {
		return ErrClientNotInitialized
	}
	return nil
}

// splitHostPort 拆分 host:port（缺省端口 9669）。
func splitHostPort(h string) (string, int, error) {
	idx := strings.LastIndex(h, ":")
	if idx < 0 {
		return h, 9669, nil
	}
	host := h[:idx]
	port := 9669
	var err error
	if port, err = atoiDefault(h[idx+1:], 9669); err != nil {
		return "", 0, fmt.Errorf("invalid port in host %q", h)
	}
	if host == "" {
		return "", 0, fmt.Errorf("empty host in %q", h)
	}
	return host, port, nil
}
