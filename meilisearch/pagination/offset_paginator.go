package pagination

import (
	"github.com/tx7do/go-crud/meilisearch/query"
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// OffsetPaginator 基于 Offset 的分页器（Meilisearch 版）
type OffsetPaginator struct {
	impl shared.Paginator
}

func NewOffsetPaginator() *OffsetPaginator {
	return &OffsetPaginator{
		impl: paginator.NewOffsetPaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 offset/limit 更新内部状态并将 skip/limit 设置到 query.Builder。
// 若 limit <= 0（未设置或无效），返回原 builder。
func (p *OffsetPaginator) BuildClause(builder *query.Builder, offset, limit int) *query.Builder {
	impl := paginator.NewOffsetPaginatorWithDefault().
		WithOffset(offset).
		WithLimit(limit)

	lim := impl.Limit()
	off := impl.Offset()

	if lim <= 0 {
		return builder
	}

	builder.SetSkipLimit(int64(off), int64(lim))
	return builder
}
