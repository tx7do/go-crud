package pagination

import (
	"github.com/tx7do/go-crud/doris/query"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// PagePaginator 基于页码的分页器（Doris 版）
// 不再返回 GORM scope，而是直接构造 Doris 的 LIMIT/OFFSET 子句。
// 使用示例： sql := "SELECT ... " + p.BuildClause(page, size)
type PagePaginator struct {
	impl pagination.Paginator
}

func NewPagePaginator() *PagePaginator {
	return &PagePaginator{
		impl: paginator.NewPagePaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 page/size 更新内部状态并返回 Doris 的 LIMIT/OFFSET 子句。
// size <= 0（未设置或无效）不会产生空子句：内部分页器会把 size 规整到
// [1, paginator.MaxLimit] 区间，因此最少返回 "LIMIT 1"。
// 当 offset 为 0 时仅返回 "LIMIT <n>"，否则返回 "LIMIT <n> OFFSET <m>"。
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
		return builder.Offset(off).Limit(lim)
	}

	return builder.Limit(lim)
}
