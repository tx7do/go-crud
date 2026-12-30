package pagination

import (
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/typesense/query"
)

// OffsetPaginator 基于 Offset 的分页器（Typesense 版）。
// Typesense v27+ 检索端点原生支持 offset/limit 参数。
type OffsetPaginator struct {
	impl shared.Paginator
}

func NewOffsetPaginator() *OffsetPaginator {
	return &OffsetPaginator{
		impl: paginator.NewOffsetPaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 offset/limit 更新内部状态并将 offset/limit 设置到 query.Builder。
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
