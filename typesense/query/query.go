// Package query 构建 Typesense 检索请求（*api.SearchCollectionParams）。
//
// Builder 汇聚五类信息并输出单一请求形态（Typesense 的列表与全文检索
// 共用 /documents/search 端点，q 为空即纯过滤浏览）：
//   - 过滤条件（filter_by，&& 合并；OR 由 filter 子包以括号组并入）
//   - 全文关键词 q + query_by（可检索字段，q 非空时必填）
//   - 排序（sort_by，逗号分隔 `field:desc`）
//   - 字段投影（include_fields）
//   - 分页（page/per_page 或原生 offset/limit，两种模式互斥）
package query

import (
	"strings"

	api "github.com/typesense/typesense-go/v4/typesense/api"

	"github.com/tx7do/go-crud/typesense/expr"
)

// DefaultPageSize 页大小缺省值（与共享分页器默认一致）。
const DefaultPageSize = int64(10)

type Builder struct {
	// base 整体替换的过滤表达式（StructuredFilter 的 AND 根；
	// Where 注入的租户/游标条件与其 && 合并，不清除已有条件）。
	base string

	// conds && 合并的条件片段。
	conds []string

	q       string
	queryBy []string

	sortBy       []string
	includeAttrs []string
	excludeAttrs []string

	offset, limit int64
	hasOffset     bool
	hasLimit      bool

	page, perPage int64
	hasPage       bool
}

func NewQueryBuilder() *Builder {
	return &Builder{}
}

// Where 追加一个 && 条件片段（空片段忽略）。
// 租户强制与游标分页经由此入口合并，不清除调用方已有条件。
func (b *Builder) Where(cond string) *Builder {
	if b == nil || cond == "" {
		return b
	}
	b.conds = append(b.conds, cond)
	return b
}

// SetFilter 整体替换过滤表达式（结构化过滤的根入口）。
// 后续 Where 仍与之 && 合并——注入顺序不影响租户/游标条件生效。
func (b *Builder) SetFilter(filter string) *Builder {
	if b == nil {
		return b
	}
	b.base = filter
	return b
}

// SetTextSearch 设置全文关键词（q 参数；q 为空即纯过滤浏览模式）。
func (b *Builder) SetTextSearch(q string) *Builder {
	if b == nil {
		return b
	}
	b.q = q
	return b
}

// SetQueryBy 设置可检索字段（逗号分隔；q 非空时服务端必填）。
func (b *Builder) SetQueryBy(fields ...string) *Builder {
	if b == nil {
		return b
	}
	b.queryBy = append(b.queryBy, fields...)
	return b
}

// SetEqual 追加 `field := value`。
func (b *Builder) SetEqual(field string, value any) *Builder {
	return b.Where(expr.Equal(field, value))
}

// SetNotEqual 追加 `field:!=value`。
func (b *Builder) SetNotEqual(field string, value any) *Builder {
	return b.Where(expr.NotEqual(field, value))
}

// SetGreaterThan 追加 `field:>value`。
func (b *Builder) SetGreaterThan(field string, value any) *Builder {
	return b.Where(expr.GreaterThan(field, value))
}

// SetGreaterThanOrEqual 追加 `field:>=value`。
func (b *Builder) SetGreaterThanOrEqual(field string, value any) *Builder {
	return b.Where(expr.GreaterOrEqual(field, value))
}

// SetLessThan 追加 `field:<value`。
func (b *Builder) SetLessThan(field string, value any) *Builder {
	return b.Where(expr.LessThan(field, value))
}

// SetLessThanOrEqual 追加 `field:<=value`。
func (b *Builder) SetLessThanOrEqual(field string, value any) *Builder {
	return b.Where(expr.LessOrEqual(field, value))
}

// SetBetween 追加 `field:[start..end]`（原生闭区间）。
func (b *Builder) SetBetween(field string, start, end any) *Builder {
	return b.Where(expr.Between(field, start, end))
}

// SetIn 追加 `field:=[v1, v2]`（精确多值）。
func (b *Builder) SetIn(field string, values []any) *Builder {
	return b.Where(expr.In(field, values))
}

// SetNotIn 追加 `field:!=[v1, v2]`（排除多值）。
func (b *Builder) SetNotIn(field string, values []any) *Builder {
	return b.Where(expr.NotIn(field, values))
}

// SetNotExists 追加 `:!field`（字段不存在）。
func (b *Builder) SetNotExists(field string) *Builder {
	return b.Where(expr.NotExists(field))
}

// SetSort 追加排序字段（`field:asc` / `field:desc`，最终逗号连接）。
// 字段须在 schema 中声明 sort: true。
func (b *Builder) SetSort(field string, asc bool) *Builder {
	if b == nil || field == "" {
		return b
	}
	dir := "asc"
	if !asc {
		dir = "desc"
	}
	b.sortBy = append(b.sortBy, expr.QuoteAttr(field)+":"+dir)
	return b
}

// SetSortWithPriority 追加预先构造好的排序串（如 `_text_match:desc`），原样透传。
func (b *Builder) SetSortWithPriority(sorts []string) *Builder {
	if b == nil {
		return b
	}
	b.sortBy = append(b.sortBy, sorts...)
	return b
}

// SetSource 设置字段投影（include_fields）。
func (b *Builder) SetSource(fields ...string) *Builder {
	if b == nil {
		return b
	}
	b.includeAttrs = append(b.includeAttrs, fields...)
	return b
}

// SetExcludeSource 设置排除字段（exclude_fields）。
func (b *Builder) SetExcludeSource(fields ...string) *Builder {
	if b == nil {
		return b
	}
	b.excludeAttrs = append(b.excludeAttrs, fields...)
	return b
}

// SetSkipLimit 应用 offset/limit 分页（v27+ 原生 offset/limit 参数）。
func (b *Builder) SetSkipLimit(offset, limit int64) *Builder {
	if b == nil {
		return b
	}
	if limit <= 0 {
		return b
	}
	b.hasOffset, b.hasLimit = true, true
	b.offset, b.limit = offset, limit
	return b
}

// SetLimit 仅应用 limit（offset 保持不变）。
func (b *Builder) SetLimit(limit int64) *Builder {
	if b == nil {
		return b
	}
	if limit <= 0 {
		return b
	}
	b.hasLimit = true
	b.limit = limit
	return b
}

// SetPage 应用 page/perPage 分页（page 从 1 起）。
// page < 1 归一为 1；size <= 0 使用 DefaultPageSize。
func (b *Builder) SetPage(page, size int64) *Builder {
	if b == nil {
		return b
	}
	if page < 1 {
		page = 1
	}
	if size <= 0 {
		size = DefaultPageSize
	}
	b.hasPage = true
	b.page, b.perPage = page, size
	return b
}

// IsPageMode 是否处于 page 分页模式（与 offset/limit 模式互斥）。
func (b *Builder) IsPageMode() bool {
	if b == nil {
		return false
	}
	return b.hasPage
}

// BuildFilter 输出过滤表达式：SetFilter 的整体表达式与 Where 片段做 && 合并，
// 双方都为空时返回空串。
func (b *Builder) BuildFilter() string {
	if b == nil {
		return ""
	}
	conds := expr.And(b.conds...)
	switch {
	case b.base != "" && conds != "":
		return "(" + b.base + ") && " + conds
	case b.base != "":
		return b.base
	default:
		return conds
	}
}

// BuildSearch 产出检索请求（q 为空即纯过滤浏览，Found 仍为精确总数）。
func (b *Builder) BuildSearch() *api.SearchCollectionParams {
	req := &api.SearchCollectionParams{}
	if b == nil {
		return req
	}
	q := b.q
	req.Q = &q
	if f := b.BuildFilter(); f != "" {
		req.FilterBy = stringPtr(f)
	}
	if len(b.queryBy) > 0 {
		req.QueryBy = stringPtr(strings.Join(b.queryBy, ","))
	}
	if len(b.sortBy) > 0 {
		req.SortBy = stringPtr(strings.Join(b.sortBy, ","))
	}
	if len(b.includeAttrs) > 0 {
		req.IncludeFields = stringPtr(strings.Join(b.includeAttrs, ","))
	}
	if len(b.excludeAttrs) > 0 {
		req.ExcludeFields = stringPtr(strings.Join(b.excludeAttrs, ","))
	}
	if b.hasPage {
		req.Page = intPtr(int(b.page))
		req.PerPage = intPtr(int(b.perPage))
	} else if b.hasOffset || b.hasLimit {
		if b.hasOffset {
			req.Offset = intPtr(int(b.offset))
		}
		if b.hasLimit {
			req.Limit = intPtr(int(b.limit))
		}
	}
	return req
}

func stringPtr(s string) *string { return &s }

func intPtr(i int) *int { return &i }
