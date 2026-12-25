package pagination

import (
	"github.com/tx7do/go-crud/doris/query"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// OffsetPaginator 基于 Offset 的分页器（Doris 版）
// 不再返回 GORM scope，而是直接构造 Doris 的 LIMIT/OFFSET 子句字符串。
// 使用示例： sql := "SELECT ... " + p.BuildClause(offset, limit)
type OffsetPaginator struct {
	impl pagination.Paginator
}

func NewOffsetPaginator() *OffsetPaginator {
	return &OffsetPaginator{
		impl: paginator.NewOffsetPaginatorWithDefault(),
	}
}

// BuildClause 根据传入的 offset/limit 更新内部状态并返回 Doris 的 LIMIT/OFFSET 子句。
// limit <= 0（未设置或无效）不会产生空子句：内部分页器会把 limit 规整到
// [1, paginator.MaxLimit] 区间，因此最少返回 "LIMIT 1"。
// 当 offset 为 0 时仅返回 "LIMIT <n>"，否则返回 "LIMIT <n> OFFSET <m>"。
func (p *OffsetPaginator) BuildClause(builder *query.Builder, offset, limit int) *query.Builder {
	impl := paginator.NewOffsetPaginatorWithDefault().
		WithOffset(offset).
		WithLimit(limit)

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
