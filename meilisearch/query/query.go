// Package query 构建 Meilisearch 检索/文档浏览请求。
//
// Builder 汇聚四类信息并输出两种请求形态：
//   - 过滤条件（字符串表达式，AND 合并；OR 由 filter 子包以括号组并入）
//   - 全文关键词 q / 排序 / 字段投影
//   - 分页（offset/limit 或 page/hitsPerPage 两种模式，互斥）
//
// BuildSearch 产出全文检索请求（/indexes/{uid}/search），
// BuildBrowse 产出文档浏览请求（/indexes/{uid}/documents，精确 Total）。
package query

import (
	meilisearch "github.com/meilisearch/meilisearch-go"

	"github.com/tx7do/go-crud/meilisearch/expr"
)

// DefaultPageSize 页大小缺省值（与共享分页器默认一致）。
const DefaultPageSize = int64(10)

type Builder struct {
	// base 整体替换的过滤表达式（StructuredFilter 的 AND 根；
	// Where 注入的租户/游标条件与其做 AND 合并，不清除已有条件）。
	base string

	// conds AND 合并的条件片段。
	conds []string

	q string

	sort       []string
	attributes []string

	offset, limit int64
	hasOffset     bool
	hasLimit      bool

	page, hitsPerPage int64
	hasPage           bool
}

func NewQueryBuilder() *Builder {
	return &Builder{}
}

// Where 追加一个 AND 条件片段（空片段忽略）。
// 租户强制与游标分页经由此入口合并，不清除调用方已有条件。
func (b *Builder) Where(cond string) *Builder {
	if b == nil || cond == "" {
		return b
	}
	b.conds = append(b.conds, cond)
	return b
}

// SetFilter 整体替换过滤表达式（结构化过滤的根入口）。
// 后续 Where 仍与之 AND 合并——注入顺序不影响租户/游标条件生效。
func (b *Builder) SetFilter(filter string) *Builder {
	if b == nil {
		return b
	}
	b.base = filter
	return b
}

// SetTextSearch 设置全文关键词（search 端点的 q 参数；browse 端点忽略）。
func (b *Builder) SetTextSearch(q string) *Builder {
	if b == nil {
		return b
	}
	b.q = q
	return b
}

// SetEqual 追加 `field = value`。
func (b *Builder) SetEqual(field string, value any) *Builder {
	return b.Where(expr.Equal(field, value))
}

// SetNotEqual 追加 `field != value`。
func (b *Builder) SetNotEqual(field string, value any) *Builder {
	return b.Where(expr.NotEqual(field, value))
}

// SetGreaterThan 追加 `field > value`。
func (b *Builder) SetGreaterThan(field string, value any) *Builder {
	return b.Where(expr.GreaterThan(field, value))
}

// SetGreaterThanOrEqual 追加 `field >= value`。
func (b *Builder) SetGreaterThanOrEqual(field string, value any) *Builder {
	return b.Where(expr.GreaterOrEqual(field, value))
}

// SetLessThan 追加 `field < value`。
func (b *Builder) SetLessThan(field string, value any) *Builder {
	return b.Where(expr.LessThan(field, value))
}

// SetLessThanOrEqual 追加 `field <= value`。
func (b *Builder) SetLessThanOrEqual(field string, value any) *Builder {
	return b.Where(expr.LessOrEqual(field, value))
}

// SetBetween 追加 `field start TO end`（两端闭区间）。
func (b *Builder) SetBetween(field string, start, end any) *Builder {
	return b.Where(expr.Between(field, start, end))
}

// SetIn 追加 `field IN [...]`。
func (b *Builder) SetIn(field string, values []any) *Builder {
	return b.Where(expr.In(field, values))
}

// SetNotIn 追加 `field NOT IN [...]`。
func (b *Builder) SetNotIn(field string, values []any) *Builder {
	return b.Where(expr.NotIn(field, values))
}

// SetExists 追加 `field EXISTS`。
func (b *Builder) SetExists(field string) *Builder {
	return b.Where(expr.Exists(field))
}

// SetNotExists 追加 `field NOT EXISTS`。
func (b *Builder) SetNotExists(field string) *Builder {
	return b.Where(expr.NotExists(field))
}

// SetIsNull 追加 `field IS NULL`。
func (b *Builder) SetIsNull(field string) *Builder {
	return b.Where(expr.IsNull(field))
}

// SetIsNotNull 追加 `field IS NOT NULL`。
func (b *Builder) SetIsNotNull(field string) *Builder {
	return b.Where(expr.IsNotNull(field))
}

// SetSort 追加排序字段（`field:asc` / `field:desc`）。
// 属性须已配置 sortableAttributes。
func (b *Builder) SetSort(field string, asc bool) *Builder {
	if b == nil || field == "" {
		return b
	}
	dir := "asc"
	if !asc {
		dir = "desc"
	}
	b.sort = append(b.sort, expr.QuoteAttr(field)+":"+dir)
	return b
}

// SetSortWithPriority 追加预先构造好的排序串（如游标排序），原样透传。
func (b *Builder) SetSortWithPriority(sorts []string) *Builder {
	if b == nil {
		return b
	}
	b.sort = append(b.sort, sorts...)
	return b
}

// SetSource 设置字段投影（search 端点 attributesToRetrieve /
// browse 端点 fields）。
func (b *Builder) SetSource(fields ...string) *Builder {
	if b == nil {
		return b
	}
	b.attributes = append(b.attributes, fields...)
	return b
}

// SetSkipLimit 应用 offset/limit 分页（offset 模式）。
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

// SetPage 应用 page/hitsPerPage 分页（page 模式，服务端返回精确 totalHits）。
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
	b.page, b.hitsPerPage = page, size
	return b
}

// IsPageMode 是否处于 page 分页模式（决定响应中 totalHits / estimatedTotalHits）。
func (b *Builder) IsPageMode() bool {
	if b == nil {
		return false
	}
	return b.hasPage
}

// BuildFilter 输出过滤表达式：SetFilter 的整体表达式与 Where 片段做 AND 合并，
// 双方都为空时返回空串。
func (b *Builder) BuildFilter() string {
	if b == nil {
		return ""
	}
	conds := expr.And(b.conds...)
	switch {
	case b.base != "" && conds != "":
		return "(" + b.base + ") AND " + conds
	case b.base != "":
		return b.base
	default:
		return conds
	}
}

// BuildSearch 产出全文检索请求（/indexes/{uid}/search）。
func (b *Builder) BuildSearch() *meilisearch.SearchRequest {
	req := &meilisearch.SearchRequest{}
	if b == nil {
		return req
	}
	req.Query = b.q
	if f := b.BuildFilter(); f != "" {
		req.Filter = f
	}
	if len(b.sort) > 0 {
		req.Sort = append([]string(nil), b.sort...)
	}
	if len(b.attributes) > 0 {
		req.AttributesToRetrieve = append([]string(nil), b.attributes...)
	}
	if b.hasPage {
		// page 模式：服务端返回精确 totalHits/totalPages
		req.Page = b.page
		hpp := b.hitsPerPage
		req.HitsPerPage = &hpp
	} else if b.hasOffset || b.hasLimit {
		// offset 模式：服务端返回估算 estimatedTotalHits
		if b.hasOffset {
			req.Offset = b.offset
		}
		if b.hasLimit {
			req.Limit = b.limit
		}
	}
	return req
}

// BuildBrowse 产出文档浏览请求（/indexes/{uid}/documents）与过滤表达式。
// DocumentsQuery 仅支持 offset/limit，page 模式在此换算为 offset。
func (b *Builder) BuildBrowse() (*meilisearch.DocumentsQuery, string) {
	req := &meilisearch.DocumentsQuery{}
	if b == nil {
		return req, ""
	}
	req.Filter = b.BuildFilter()
	if req.Filter == "" {
		req.Filter = nil
	}
	if len(b.sort) > 0 {
		req.Sort = append([]string(nil), b.sort...)
	}
	if len(b.attributes) > 0 {
		req.Fields = append([]string(nil), b.attributes...)
	}
	if b.hasPage {
		req.Offset = (b.page - 1) * b.hitsPerPage
		req.Limit = b.hitsPerPage
	} else if b.hasOffset {
		req.Offset = b.offset
	}
	if b.hasLimit {
		req.Limit = b.limit
	}
	return req, stringOrEmpty(req.Filter)
}

// stringOrEmpty 把 any 型过滤器还原为字符串（browse 请求体内为 string 时）。
func stringOrEmpty(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}
