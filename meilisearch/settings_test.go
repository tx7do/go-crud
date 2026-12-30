package meilisearch

// 索引设置管理（settings.go）的离线测试：捕获面断言参数下发正确，
// 回放面断言任务等待语义与错误映射。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

func TestSettings_UpdateAttributes(t *testing.T) {
	_, fi, c := newFakeClientWithSvc(t)
	ctx := context.Background()

	require.NoError(t, c.UpdateFilterableAttributes(ctx, "idx", []any{"tenant_id", "status"}))
	require.NotNil(t, fi.filterableAttrs)
	assert.Equal(t, []any{"tenant_id", "status"}, *fi.filterableAttrs)

	require.NoError(t, c.UpdateSortableAttributes(ctx, "idx", []string{"id", "createdAt"}))
	require.NotNil(t, fi.sortableAttrs)
	assert.Equal(t, []string{"id", "createdAt"}, *fi.sortableAttrs)

	require.NoError(t, c.UpdateSearchableAttributes(ctx, "idx", []string{"title"}))
	require.NotNil(t, fi.searchableAttrs)
	assert.Equal(t, []string{"title"}, *fi.searchableAttrs)

	require.NoError(t, c.UpdateDisplayedAttributes(ctx, "idx", []string{"id", "title"}))
	require.NotNil(t, fi.displayedAttrs)
	assert.Equal(t, []string{"id", "title"}, *fi.displayedAttrs)
}

func TestSettings_UpdatePaginationMaxTotalHits(t *testing.T) {
	_, fi, c := newFakeClientWithSvc(t)

	require.NoError(t, c.UpdatePaginationMaxTotalHits(context.Background(), "idx", 10000))
	require.NotNil(t, fi.paginationSetting)
	assert.Equal(t, int64(10000), fi.paginationSetting.MaxTotalHits)
}

func TestSettings_GetSettings(t *testing.T) {
	_, _, c := newFakeClientWithSvc(t)

	settings, err := c.GetSettings(context.Background(), "idx")
	require.NoError(t, err)
	require.NotNil(t, settings)
	assert.Equal(t, []string{"tenant_id"}, settings.FilterableAttributes)
	assert.Equal(t, []string{"id"}, settings.SortableAttributes)
}

func TestSettings_Guards(t *testing.T) {
	_, _, c := newFakeClientWithSvc(t)

	var nilClient *Client
	ctx := context.Background()

	// nil 客户端
	assert.ErrorIs(t, nilClient.UpdateFilterableAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateSortableAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateSearchableAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateDisplayedAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdatePaginationMaxTotalHits(ctx, "idx", 100), ErrClientNotInitialized)
	_, err := nilClient.GetSettings(ctx, "idx")
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	// 空 uid
	assert.ErrorIs(t, c.UpdateFilterableAttributes(ctx, "", nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdateSortableAttributes(ctx, "", nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdateSearchableAttributes(ctx, "", nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdateDisplayedAttributes(ctx, "", nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdatePaginationMaxTotalHits(ctx, "", 100), ErrInvalidRequest)
	_, err = c.GetSettings(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestSettings_AsyncWriteModeSkipsWait(t *testing.T) {
	// waitForWrite=false：设置更新仅提交任务不等待终态——
	// 以 waitErr 注入证明「未触达 WaitForTask」，否则会回放失败
	svc := &fakeServiceManager{
		index:     &fakeIndexManager{},
		waitTasks: make(map[int64]*meilisearch.Task),
	}
	c, err := NewClient(WithServiceManager(svc), WithWaitForWrite(false))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	svc.waitErr = assert.AnError

	require.NoError(t, c.UpdateFilterableAttributes(context.Background(), "idx", []any{"a"}))
}
