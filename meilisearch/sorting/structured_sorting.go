// Package sorting 将结构化排序指令转换为 Meilisearch 的 `field:asc|desc` 排序串。
//
// 排序属性必须已在索引设置中配置 sortableAttributes，否则服务端以
// invalid_search_sortable_attributes / invalid_document_sortable_positions 拒绝。
// 无显式排序时全文检索保留相关性（ranking rules）排序。
package sorting

import (
	"strings"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/query"
	"github.com/tx7do/go-utils/stringcase"
)

// StructuredSorting 结构化排序器（无状态，值接收者）。
type StructuredSorting struct{}

// NewStructuredSorting 创建实例。
func NewStructuredSorting() *StructuredSorting {
	return &StructuredSorting{}
}

// BuildOrderClause 根据传入的排序指令构造 `field:asc|desc` 并应用到 builder。
func (ss StructuredSorting) BuildOrderClause(builder *query.Builder, orders []*paginationV1.Sorting) *query.Builder {
	if builder == nil || len(orders) == 0 {
		return builder
	}
	for _, o := range orders {
		if o == nil {
			continue
		}
		field := strings.TrimSpace(o.GetField())
		if field == "" {
			continue
		}
		// 字段名处理，允许点用于嵌套属性
		var col string
		if strings.Contains(field, ".") {
			parts := strings.SplitN(field, ".", 2)
			col = stringcase.ToSnakeCase(parts[0]) + "." + parts[1]
		} else {
			col = stringcase.ToSnakeCase(field)
		}
		asc := true
		if o.GetDirection() == paginationV1.Sorting_DESC {
			asc = false
		}
		builder.SetSort(col, asc)
	}
	return builder
}

// BuildOrderClauseWithDefaultField 当 orders 为空时使用默认排序字段。
func (ss StructuredSorting) BuildOrderClauseWithDefaultField(builder *query.Builder, orders []*paginationV1.Sorting, defaultOrderField string, defaultDesc bool) *query.Builder {
	if builder == nil {
		return builder
	}
	if len(orders) == 0 {
		if strings.TrimSpace(defaultOrderField) == "" {
			return builder
		}
		order := paginationV1.Sorting_ASC
		if defaultDesc {
			order = paginationV1.Sorting_DESC
		}
		orders = []*paginationV1.Sorting{
			{
				Field:     defaultOrderField,
				Direction: order,
			},
		}
	}
	return ss.BuildOrderClause(builder, orders)
}
