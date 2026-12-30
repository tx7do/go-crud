package pagination

import (
	"github.com/tx7do/go-crud/meilisearch/query"
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// PagePaginator 基于页码的分页器（Meilisearch 版）。
// page 模式走服务端 page/hitsPerPage 参数，响应返回精确 totalHits。
type PagePaginator struct {
	impl shared.Paginator
}

func NewPagePaginator() *PagePaginator {
	return &PagePaginator{
		impl: paginator.NewPagePaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 page/size 更新内部状态并将 page/size 设置到 query.Builder。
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
