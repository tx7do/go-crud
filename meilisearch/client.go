package meilisearch

import (
	"context"
	"fmt"
	"sync"
	"time"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

// Client Meilisearch 客户端封装。
//
// SDK 的 ServiceManager / IndexManager 均为接口：本结构仅做参数组装、
// 错误映射与任务等待语义；测试可通过 WithServiceManager 注入伪造实现
// （见 fakeclient_test.go），无需自建抽象层。
//
// 写入（增删改文档）在 Meilisearch 中是异步任务：Client 层方法返回
// *meilisearch.TaskInfo（原生异步语义）；Repository / 设置方法按
// waitForWrite 配置等待任务终态后再返回（默认开启，同步语义）。
type Client struct {
	svc meilisearch.ServiceManager

	host       string
	apiKey     string
	primaryKey string // 模块级默认主键；未配置时探测索引配置，再退 DefaultPrimaryKey

	waitForWrite bool
	waitInterval time.Duration
	waitTimeout  time.Duration

	pkMu     sync.RWMutex
	pkCache  map[string]string
	pkLoaded map[string]bool
}

// NewClient 创建 Meilisearch 客户端。
//
// 默认 lazy 连接（不主动探测健康，与 mongo 驱动一致）；显式注入
// WithServiceManager 时跳过拨号直接复用实例。
func NewClient(opts ...Option) (*Client, error) {
	c := &Client{
		host:         DefaultHost,
		waitForWrite: defaultWaitForWrite,
		waitInterval: defaultWaitInterval,
		waitTimeout:  defaultWaitTimeout,
		pkCache:      make(map[string]string),
		pkLoaded:     make(map[string]bool),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.svc != nil {
		return c, nil
	}
	if c.host == "" {
		return nil, fmt.Errorf("%w: host is empty", ErrInvalidRequest)
	}

	var sdkOpts []meilisearch.Option
	if c.apiKey != "" {
		sdkOpts = append(sdkOpts, meilisearch.WithAPIKey(c.apiKey))
	}
	c.svc = meilisearch.New(c.host, sdkOpts...)
	return c, nil
}

// Close 释放底层连接。
func (c *Client) Close() {
	if c == nil || c.svc == nil {
		return
	}
	c.svc.Close()
}

// guardService 空客户端守卫（零值/注入 nil 后调用）。
func (c *Client) guardService() error {
	if c == nil || c.svc == nil {
		return ErrClientNotInitialized
	}
	return nil
}

// index 取索引管理器；uid 为空视为编程错误。
func (c *Client) index(uid string) meilisearch.IndexManager {
	return c.svc.Index(uid)
}

// CheckConnect 探测服务健康（3s 短超时）。
func (c *Client) CheckConnect() bool {
	if err := c.guardService(); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health, err := c.svc.Health(ctx)
	return err == nil && health != nil && health.Status == "available"
}

// Version 返回服务端版本信息。
func (c *Client) Version(ctx context.Context) (*meilisearch.Version, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	ver, err := c.svc.Version(ctx)
	if err != nil {
		return nil, wrapError(err, ErrRequestFailed, ErrRequestFailed)
	}
	return ver, nil
}

// IndexExists 判断索引是否存在。
func (c *Client) IndexExists(ctx context.Context, uid string) (bool, error) {
	if err := c.guardService(); err != nil {
		return false, err
	}
	if uid == "" {
		return false, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	if _, err := c.svc.GetIndex(ctx, uid); err != nil {
		var mErr *meilisearch.Error
		if isNotFoundErr(err, &mErr) {
			return false, nil
		}
		return false, wrapError(err, ErrRequestFailed, ErrIndexNotFound)
	}
	return true, nil
}

// isNotFoundErr 判断错误是否为「索引/文档不存在」类（404 或对应 API 错误码）。
func isNotFoundErr(err error, mErr **meilisearch.Error) bool {
	if !asMeiliError(err, mErr) {
		return false
	}
	switch (*mErr).APIError.Code {
	case meilisearch.APIErrCodeIndexNotFound, meilisearch.APIErrCodeDocumentNotFound:
		return true
	}
	return (*mErr).StatusCode == 404
}

// asMeiliError 断言错误链中的 *meilisearch.Error。
func asMeiliError(err error, target **meilisearch.Error) bool {
	for err != nil {
		if e, ok := err.(*meilisearch.Error); ok {
			*target = e
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// CreateIndex 创建索引（等待任务终态）。索引已存在时返回 ErrIndexAlreadyExists。
func (c *Client) CreateIndex(ctx context.Context, uid string, primaryKey string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.svc.CreateIndex(ctx, &meilisearch.IndexConfig{
		Uid:        uid,
		PrimaryKey: primaryKey,
	})
	if err != nil {
		return wrapError(err, ErrCreateIndex, ErrIndexNotFound)
	}
	// 任务终态失败（含已存在冲突）映射为语义化哨兵。
	task, err := c.waitTask(ctx, info)
	if err != nil && taskErrorAPIErrorCode(task) == meilisearch.APIErrCodeIndexAlreadyExists {
		return fmt.Errorf("%w: index %q already exists", ErrIndexAlreadyExists, uid)
	}
	return err
}

// EnsureIndex 索引不存在时创建。
func (c *Client) EnsureIndex(ctx context.Context, uid string, primaryKey string) error {
	exists, err := c.IndexExists(ctx, uid)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return c.CreateIndex(ctx, uid, primaryKey)
}

// DeleteIndex 删除索引（等待任务终态）。索引不存在视为删除成功（幂等）——
// 服务端把「删除不存在的索引」受理为任务后以 index_not_found 失败。
func (c *Client) DeleteIndex(ctx context.Context, uid string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.svc.DeleteIndex(ctx, uid)
	if err != nil {
		return wrapError(err, ErrDeleteIndex, ErrIndexNotFound)
	}
	task, err := c.waitTask(ctx, info)
	if err != nil && taskErrorAPIErrorCode(task) == meilisearch.APIErrCodeIndexNotFound {
		return nil
	}
	return err
}

// PrimaryKey 返回索引主键字段名：模块配置优先，其次索引配置，最后 DefaultPrimaryKey。
// 探测结果按 uid 缓存。
func (c *Client) PrimaryKey(ctx context.Context, uid string) (string, error) {
	if err := c.guardService(); err != nil {
		return "", err
	}
	if c.primaryKey != "" {
		return c.primaryKey, nil
	}
	if uid == "" {
		return "", fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}

	c.pkMu.RLock()
	pk, loaded := c.pkCache[uid]
	c.pkMu.RUnlock()
	if loaded {
		return pk, nil
	}

	res, err := c.svc.GetIndex(ctx, uid)
	if err != nil {
		return "", wrapError(err, ErrRequestFailed, ErrIndexNotFound)
	}
	pk = res.PrimaryKey
	if pk == "" {
		pk = DefaultPrimaryKey
	}

	c.pkMu.Lock()
	c.pkCache[uid] = pk
	c.pkLoaded[uid] = true
	c.pkMu.Unlock()
	return pk, nil
}

// AddDocuments 新增（add-or-replace）文档，返回任务信息（异步，不等待）。
func (c *Client) AddDocuments(ctx context.Context, uid string, documents any, opts *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).AddDocuments(ctx, documents, opts)
	if err != nil {
		return nil, wrapError(err, ErrInsertDocument, ErrIndexNotFound)
	}
	return info, nil
}

// UpdateDocuments 部分更新（add-or-update）文档，返回任务信息（异步，不等待）。
// 文档只需携带主键与待更新字段。
func (c *Client) UpdateDocuments(ctx context.Context, uid string, documents any, opts *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdateDocuments(ctx, documents, opts)
	if err != nil {
		return nil, wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	return info, nil
}

// GetDocument 按主键读取单个文档。
func (c *Client) GetDocument(ctx context.Context, uid string, identifier string, fields []string, out any) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	if identifier == "" {
		return fmt.Errorf("%w: document identifier is empty", ErrInvalidRequest)
	}
	if out == nil {
		return fmt.Errorf("%w: out is nil", ErrInvalidRequest)
	}
	err := c.index(uid).GetDocument(ctx, identifier, &meilisearch.DocumentQuery{
		Fields: fields,
	}, out)
	if err != nil {
		return wrapError(err, ErrGetDocument, ErrDocumentNotFound)
	}
	return nil
}

// GetDocuments 文档列表（browse 端点）：支持 Filter / Sort / Fields /
// Offset / Limit / Ids，返回精确 Total。全文检索请使用 Search。
func (c *Client) GetDocuments(ctx context.Context, uid string, param *meilisearch.DocumentsQuery, resp *meilisearch.DocumentsResult) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	if resp == nil {
		return fmt.Errorf("%w: documents result is nil", ErrInvalidRequest)
	}
	if param == nil {
		param = &meilisearch.DocumentsQuery{}
	}
	if err := c.index(uid).GetDocuments(ctx, param, resp); err != nil {
		return wrapError(err, ErrGetDocument, ErrIndexNotFound)
	}
	return nil
}

// Search 全文检索。
func (c *Client) Search(ctx context.Context, uid string, request *meilisearch.SearchRequest) (*meilisearch.SearchResponse, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	if request == nil {
		return nil, fmt.Errorf("%w: search request is nil", ErrInvalidRequest)
	}
	res, err := c.index(uid).Search(ctx, request.Query, request)
	if err != nil {
		return nil, wrapError(err, ErrSearchDocument, ErrIndexNotFound)
	}
	return res, nil
}

// DeleteDocument 按主键删除单个文档，返回任务信息（异步，不等待）。
func (c *Client) DeleteDocument(ctx context.Context, uid string, identifier string) (*meilisearch.TaskInfo, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).DeleteDocument(ctx, identifier, nil)
	if err != nil {
		return nil, wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	return info, nil
}

// DeleteDocuments 按主键批量删除，返回任务信息（异步，不等待）。
func (c *Client) DeleteDocuments(ctx context.Context, uid string, identifiers []string) (*meilisearch.TaskInfo, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).DeleteDocuments(ctx, identifiers, nil)
	if err != nil {
		return nil, wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	return info, nil
}

// DeleteDocumentsByFilter 按过滤器批量删除，返回任务信息（异步，不等待）。
// 过滤器属性必须已配置 filterableAttributes。
func (c *Client) DeleteDocumentsByFilter(ctx context.Context, uid string, filter string) (*meilisearch.TaskInfo, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	if filter == "" {
		return nil, fmt.Errorf("%w: delete requires a non-empty filter", ErrInvalidRequest)
	}
	info, err := c.index(uid).DeleteDocumentsByFilter(ctx, filter, nil)
	if err != nil {
		return nil, wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	return info, nil
}

// WaitForTask 等待任务到达终态，应用模块的轮询间隔与超时配置。
// 任务终态为 failed/canceled 时返回 ErrTaskFailed。
func (c *Client) WaitForTask(ctx context.Context, taskUID int64) (*meilisearch.Task, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if c.waitTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.waitTimeout)
		defer cancel()
	}
	task, err := c.svc.WaitForTask(ctx, taskUID, c.waitInterval)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %v", ErrTaskTimeout, err)
		}
		return nil, wrapError(err, ErrRequestFailed, ErrRequestFailed)
	}
	if err := taskError(task); err != nil {
		return task, err
	}
	return task, nil
}

// waitTask 等待 info 指向的任务到达终态；info 为 nil 或异步模式（waitForWrite=false）
// 时直接返回（Repository/设置层入口统一走这里）。
func (c *Client) waitTask(ctx context.Context, info *meilisearch.TaskInfo) (*meilisearch.Task, error) {
	if !c.waitForWrite {
		return nil, nil
	}
	if info == nil {
		return nil, fmt.Errorf("%w: task info is nil", ErrTaskFailed)
	}
	return c.WaitForTask(ctx, info.TaskUID)
}
