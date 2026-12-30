package meilisearch

import (
	"context"
	"fmt"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

// 索引设置管理。
//
// Meilisearch 的过滤 / 排序 / 投影是「设置先行」：字段必须出现在
// filterableAttributes 才能过滤，出现在 sortableAttributes 才能排序，
// displayedAttributes 决定默认返回字段。设置更新同样是异步任务，
// 按模块 waitForWrite 配置等待终态。

// UpdateFilterableAttributes 更新可过滤属性列表（等待任务终态）。
func (c *Client) UpdateFilterableAttributes(ctx context.Context, uid string, attributes []any) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdateFilterableAttributes(ctx, &attributes)
	if err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	_, err = c.waitTask(ctx, info)
	return err
}

// UpdateSortableAttributes 更新可排序属性列表（等待任务终态）。
func (c *Client) UpdateSortableAttributes(ctx context.Context, uid string, attributes []string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdateSortableAttributes(ctx, &attributes)
	if err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	_, err = c.waitTask(ctx, info)
	return err
}

// UpdateSearchableAttributes 更新可检索属性列表（等待任务终态）。
// 显式配置会覆盖默认的全部字段可检索顺序（顺序即相关性权重）。
func (c *Client) UpdateSearchableAttributes(ctx context.Context, uid string, attributes []string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdateSearchableAttributes(ctx, &attributes)
	if err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	_, err = c.waitTask(ctx, info)
	return err
}

// UpdateDisplayedAttributes 更新默认返回属性列表（等待任务终态）。
func (c *Client) UpdateDisplayedAttributes(ctx context.Context, uid string, attributes []string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdateDisplayedAttributes(ctx, &attributes)
	if err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	_, err = c.waitTask(ctx, info)
	return err
}

// UpdatePaginationMaxTotalHits 更新分页总数上限 maxTotalHits
// （默认 1000；offset/limit 与 page/hitsPerPage 分页均受其约束，
// 需要 no_paging 兜底 10000 行时必须调高）。等待任务终态。
func (c *Client) UpdatePaginationMaxTotalHits(ctx context.Context, uid string, maxTotalHits int64) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if uid == "" {
		return fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	info, err := c.index(uid).UpdatePagination(ctx, &meilisearch.Pagination{
		MaxTotalHits: maxTotalHits,
	})
	if err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	_, err = c.waitTask(ctx, info)
	return err
}

// GetSettings 读取索引设置。
func (c *Client) GetSettings(ctx context.Context, uid string) (*meilisearch.Settings, error) {
	if err := c.guardService(); err != nil {
		return nil, err
	}
	if uid == "" {
		return nil, fmt.Errorf("%w: index uid is empty", ErrInvalidRequest)
	}
	settings, err := c.index(uid).GetSettings(ctx)
	if err != nil {
		return nil, wrapError(err, ErrGetDocument, ErrIndexNotFound)
	}
	return settings, nil
}
