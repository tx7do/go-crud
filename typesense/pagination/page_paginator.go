package pagination

import (
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/typesense/query"
)

// PagePaginator 基于页码的分页器（Typesense 版）。
// 对应服务端原生 page/per_page 参数（page 从 1 起）。
type PagePaginator struct {
	impl shared.Paginator
}

func NewPagePaginator() *PagePaginator {
	return &PagePaginator{
		impl: paginator.NewPagePaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 page/size 更新内部状态并将 page/per_page 设置到 query.Builder。
// size 超过 MaxLimit 时钳制到上限；size 无效（<= 0）时交给 builder.SetPage
// 归一化为默认页大小。
func (p *PagePaginator) BuildClause(builder *query.Builder, page, size int) *query.Builder {
	impl := paginator.NewPagePaginatorWithDefault().
		WithPage(page).
		WithSize(size)

	lim := impl.Limit()
	if lim <= 0 {
		return builder
	}

	if size < 1 {
		// 未设置或无效：保留 SetPage 的默认页大小语义
		builder.SetPage(int64(page), 0)
		return builder
	}

	builder.SetPage(int64(impl.Page()), int64(lim))
	return builder
}
