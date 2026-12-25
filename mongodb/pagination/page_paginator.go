package pagination

import (
	"github.com/tx7do/go-crud/mongodb/query"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// PagePaginator 基于页码的分页器（MongoDB 版）
// 使用示例： p.BuildClause(builder, page, size) 会在 builder 上设置 skip/limit
type PagePaginator struct {
	impl pagination.Paginator
}

func NewPagePaginator() *PagePaginator {
	return &PagePaginator{
		impl: paginator.NewPagePaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 page/size 将 skip/limit 设置到 query.Builder（无状态，并发安全）。
// 若 limit <= 0（未设置或无效），返回原 builder。
// 当 offset 为 0 时仅设置 limit，否则同时设置 skip 和 limit。
func (p *PagePaginator) BuildClause(builder *query.Builder, page, size int) *query.Builder {
	impl := paginator.NewPagePaginatorWithDefault().
		WithPage(page).
		WithSize(size)

	lim := impl.Limit()
	off := impl.Offset()

	if lim <= 0 {
		return builder
	}

	if off > 0 {
		builder.SetSkip(int64(off))
	}
	builder.SetLimit(int64(lim))

	return builder
}
