package typesense

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	sdk "github.com/typesense/typesense-go/v4/typesense"
	api "github.com/typesense/typesense-go/v4/typesense/api"
)

// 批量导入的默认批大小。
const DefaultBatchSize = 1000

// Client Typesense 客户端封装。
//
// SDK 高层句柄（Collections / Collection / Documents）与低层
// APIClientInterface 均为接口：本结构仅做参数组装与错误映射；测试可通过
// WithAPIClient 注入伪造实现（见 fakeclient_test.go）。
//
// Typesense 写入是同步操作：增删改即时生效并返回结果，无异步任务语义
// （与 meilisearch 模块的任务等待机制不同，无需 WaitForTask）。
type Client struct {
	cli *sdk.Client

	host              string
	nearestNode       string
	nodes             []string
	apiKey            string
	numRetries        int
	retryInterval     time.Duration
	healthcheckIntval time.Duration
	connectionTimeout time.Duration
	httpClient        *http.Client
	apiClient         sdk.APIClientInterface
}

// NewClient 创建 Typesense 客户端（lazy 连接，不主动探测健康）。
func NewClient(opts ...Option) (*Client, error) {
	c := &Client{
		host: DefaultHost,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.apiClient != nil {
		c.cli = sdk.NewClient(sdk.WithAPIClient(c.apiClient))
		return c, nil
	}

	if c.host == "" && len(c.nodes) == 0 {
		return nil, fmt.Errorf("%w: host/nodes are empty", ErrInvalidRequest)
	}

	var sdkOpts []sdk.ClientOption
	switch {
	case len(c.nodes) > 0:
		sdkOpts = append(sdkOpts, sdk.WithNodes(c.nodes))
	case c.host != "":
		sdkOpts = append(sdkOpts, sdk.WithServer(c.host))
	}
	if c.nearestNode != "" {
		sdkOpts = append(sdkOpts, sdk.WithNearestNode(c.nearestNode))
	}
	if c.apiKey != "" {
		sdkOpts = append(sdkOpts, sdk.WithAPIKey(c.apiKey))
	}
	if c.numRetries > 0 {
		sdkOpts = append(sdkOpts, sdk.WithNumRetries(c.numRetries))
	}
	if c.retryInterval > 0 {
		sdkOpts = append(sdkOpts, sdk.WithRetryInterval(c.retryInterval))
	}
	if c.healthcheckIntval > 0 {
		sdkOpts = append(sdkOpts, sdk.WithHealthcheckInterval(c.healthcheckIntval))
	}
	if c.connectionTimeout > 0 {
		sdkOpts = append(sdkOpts, sdk.WithConnectionTimeout(c.connectionTimeout))
	}
	if c.httpClient != nil {
		sdkOpts = append(sdkOpts, sdk.WithCustomHTTPClient(c.httpClient))
	}

	c.cli = sdk.NewClient(sdkOpts...)
	return c, nil
}

// Close 释放资源（SDK 无长连接池需要显式关闭；保持与其它模块一致的方法面）。
func (c *Client) Close() {}

// guardService 空客户端守卫。
func (c *Client) guardService() error {
	if c == nil || c.cli == nil {
		return ErrClientNotInitialized
	}
	return nil
}

// documents 取集合文档句柄。
func (c *Client) documents(name string) sdk.DocumentsInterface {
	return c.cli.Collection(name).Documents()
}

// CheckConnect 探测服务健康（/health，3s 短超时）。
func (c *Client) CheckConnect() bool {
	if err := c.guardService(); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ok, err := c.cli.Health(ctx, 3*time.Second)
	return err == nil && ok
}

// Search 检索（列表与全文检索共用端点；q 为空即纯过滤浏览，Found 精确）。
func (c *Client) Search(ctx context.Context, collectionName string, params *api.SearchCollectionParams) (*api.SearchResult, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if collectionName == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if params == nil {
		return nil, fmt.Errorf("%w: search params is nil", ErrInvalidRequest)
	}
	res, err := c.documents(collectionName).Search(ctx, params)
	if err != nil {
		return nil, wrapError(err, ErrSearchDocument, ErrIndexNotFound)
	}
	return res, nil
}

// UpsertDocument 新增或整体替换文档（同步生效）。
func (c *Client) UpsertDocument(ctx context.Context, collectionName string, document any) (map[string]any, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if collectionName == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	doc, err := c.documents(collectionName).Upsert(ctx, document, &api.DocumentIndexParameters{})
	if err != nil {
		return nil, wrapError(err, ErrInsertDocument, ErrIndexNotFound)
	}
	return doc, nil
}

// CreateDocument 新增文档（同主键已存在时报 ErrDocumentConflict）。
func (c *Client) CreateDocument(ctx context.Context, collectionName string, document any) (map[string]any, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if collectionName == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	doc, err := c.documents(collectionName).Create(ctx, document, &api.DocumentIndexParameters{})
	if err != nil {
		return nil, wrapError(err, ErrInsertDocument, ErrIndexNotFound)
	}
	return doc, nil
}

// BatchUpsertDocuments 批量新增或替换（JSONL 导入，upsert 动作）。
// 返回逐条导入结果；任一条目失败返回 ErrBatchInsertDocument（携带失败数）。
func (c *Client) BatchUpsertDocuments(ctx context.Context, collectionName string, documents []any, batchSize int) ([]*api.ImportDocumentResponse, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if collectionName == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if len(documents) == 0 {
		return nil, nil
	}
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	upsertAction := api.IndexActionUpsert
	params := &api.ImportDocumentsParams{Action: &upsertAction}
	all := make([]*api.ImportDocumentResponse, 0, len(documents))
	for start := 0; start < len(documents); start += batchSize {
		end := start + batchSize
		if end > len(documents) {
			end = len(documents)
		}
		batch := documents[start:end]
		results, err := c.documents(collectionName).Import(ctx, batch, params)
		if err != nil {
			return nil, wrapError(err, ErrBatchInsertDocument, ErrIndexNotFound)
		}
		all = append(all, results...)
	}

	failed := 0
	for _, r := range all {
		if r == nil || !r.Success {
			failed++
		}
	}
	if failed > 0 {
		return all, fmt.Errorf("%w: %d/%d documents failed to import", ErrBatchInsertDocument, failed, len(all))
	}
	return all, nil
}

// GetDocument 按主键读取文档（解码到 out；Typesense 无单文档字段投影参数）。
func (c *Client) GetDocument(ctx context.Context, collectionName string, documentID string, out any) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if collectionName == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if documentID == "" {
		return fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	if out == nil {
		return fmt.Errorf("%w: out is nil", ErrInvalidRequest)
	}
	doc, err := c.cli.Collection(collectionName).Document(documentID).Retrieve(ctx)
	if err != nil {
		return wrapError(err, ErrGetDocument, ErrDocumentNotFound)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	return nil
}

// UpdateDocument 按主键部分更新（patch 字段覆盖，其余保持）。
func (c *Client) UpdateDocument(ctx context.Context, collectionName string, documentID string, patch any) (map[string]any, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if collectionName == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if documentID == "" {
		return nil, fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	doc, err := c.cli.Collection(collectionName).Document(documentID).Update(ctx, patch, &api.DocumentIndexParameters{})
	if err != nil {
		return nil, wrapError(err, ErrUpdateDocument, ErrDocumentNotFound)
	}
	return doc, nil
}

// UpdateByFilter 按过滤条件批量部分更新（服务端原子执行），返回更新条数。
func (c *Client) UpdateByFilter(ctx context.Context, collectionName string, filter string, patch any) (int64, error) {
	if err := c.guardService(); err != nil {
		return 0, err
	}
	if collectionName == "" {
		return 0, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if filter == "" {
		return 0, fmt.Errorf("%w: update requires a non-empty filter", ErrInvalidRequest)
	}
	n, err := c.documents(collectionName).Update(ctx, patch, &api.UpdateDocumentsParams{FilterBy: &filter})
	if err != nil {
		return 0, wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	return int64(n), nil
}

// DeleteDocument 按主键删除文档。
func (c *Client) DeleteDocument(ctx context.Context, collectionName string, documentID string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if collectionName == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if documentID == "" {
		return fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	if _, err := c.cli.Collection(collectionName).Document(documentID).Delete(ctx); err != nil {
		return wrapError(err, ErrDeleteDocument, ErrDocumentNotFound)
	}
	return nil
}

// DeleteByFilter 按过滤条件批量删除（服务端执行），返回删除条数。
// 过滤器为空视为编程错误（fail-closed，禁止全量删除）。
func (c *Client) DeleteByFilter(ctx context.Context, collectionName string, filter string) (int64, error) {
	if err := c.guardService(); err != nil {
		return 0, err
	}
	if collectionName == "" {
		return 0, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if filter == "" {
		return 0, fmt.Errorf("%w: delete requires a non-empty filter", ErrInvalidRequest)
	}
	n, err := c.documents(collectionName).Delete(ctx, &api.DeleteDocumentsParams{FilterBy: &filter})
	if err != nil {
		return 0, wrapError(err, ErrDeleteDocument, ErrIndexNotFound)
	}
	return int64(n), nil
}
