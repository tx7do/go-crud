package meilisearch

import (
	"time"

	"github.com/tx7do/go-wind/log"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

// DefaultHost 本地默认服务地址。
const DefaultHost = "http://127.0.0.1:7700"

// 等待任务终态的默认参数。
const (
	defaultWaitForWrite = true
	defaultWaitInterval = 50 * time.Millisecond
	defaultWaitTimeout  = 30 * time.Second
)

// DefaultPrimaryKey 索引主键缺省值（Meilisearch 文档默认主键为 id）。
const DefaultPrimaryKey = "id"

type Option func(o *Client)

// WithHost 设置 Meilisearch 服务地址（含 scheme）。
func WithHost(host string) Option {
	return func(o *Client) {
		if host != "" {
			o.host = host
		}
	}
}

// WithAPIKey 设置 API Key（master key 或受限 key）。
func WithAPIKey(key string) Option {
	return func(o *Client) {
		o.apiKey = key
	}
}

// WithPrimaryKey 设置模块级默认文档主键字段名（默认 "id"）。
// 索引已配置主键时以索引配置优先（PrimaryKey 会自动探测并缓存）。
func WithPrimaryKey(pk string) Option {
	return func(o *Client) {
		if pk != "" {
			o.primaryKey = pk
		}
	}
}

// WithServiceManager 注入预构建的 SDK 服务管理器（测试用）。
// 注入后跳过拨号，直接复用该实例（milvus 模块的 WithMilvusClient 同款接缝）。
func WithServiceManager(svc meilisearch.ServiceManager) Option {
	return func(o *Client) {
		o.svc = svc
	}
}

// WithWaitForWrite 控制 Repository/设置写入是否等待任务终态（默认 true）。
// false 时 Client 层各写入方法仅返回 *TaskInfo，由调用方自行 WaitForTask。
func WithWaitForWrite(wait bool) Option {
	return func(o *Client) {
		o.waitForWrite = wait
	}
}

// WithWaitInterval 设置任务轮询间隔（默认 50ms，0 视为默认值）。
func WithWaitInterval(interval time.Duration) Option {
	return func(o *Client) {
		if interval > 0 {
			o.waitInterval = interval
		}
	}
}

// WithWaitTimeout 设置等待任务终态的超时（默认 30s；<=0 表示不限时，
// 仅受调用方 ctx 控制）。
func WithWaitTimeout(timeout time.Duration) Option {
	return func(o *Client) {
		o.waitTimeout = timeout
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
