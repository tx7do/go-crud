// Package filter 将 paginationV1.FilterExpr 结构化过滤表达式转换为
// Meilisearch 过滤表达式，并应用到 query.Builder。
//
// 算子映射约定（与 mongodb / opensearch 模块对齐，取 native 交集）：
//
//	EQ / EXACT / IEXACT    → field = v        （Meilisearch 字符串比较本身大小写不敏感）
//	NEQ                    → field != v
//	IN / NIN               → field IN [...] / field NOT IN [...]
//	GT / GTE / LT / LTE    → field > v / >= / < / <=
//	BETWEEN                → field a TO b
//	IS_NULL / IS_NOT_NULL  → field IS NULL / field IS NOT NULL
//	EXISTS                 → field EXISTS
//	CONTAINS*              → field CONTAINS 'v'      （实验特性，见下方开关）
//	STARTS_WITH*           → field STARTS WITH 'v'   （实验特性）
//	ENDS_WITH*             → field ENDS WITH 'v'     （实验特性）
//
// * CONTAINS / STARTS WITH / ENDS WITH 是 Meilisearch v1.10+ 的实验过滤特性
// （服务端需启用 --experimental-contains-filter 或对应开关），默认关闭：
//
//	命中即返回 ErrUnsupportedOperator；WithExperimentalSubString(true) 开启后发射。
//
// 无对应语义的算子（LIKE / NOT_LIKE / REGEXP / IREGEXP / JSON_CONTAINS /
// ARRAY_CONTAINS / SEARCH）一律返回 ErrUnsupportedOperator，不做静默降级；
// 全文关键词请走检索入口的 q 参数。DatePart 与 mongodb 模块一致被忽略。
package filter

import (
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/expr"
	"github.com/tx7do/go-crud/meilisearch/query"
	"github.com/tx7do/go-crud/pagination"
)

// ErrUnsupportedOperator 过滤算子在本模块无 Meilisearch 对应语义（如 LIKE/REGEXP），
// 或对应 Meilisearch 实验特性且模块未开启开关（CONTAINS 系）。
// 定义于本包以避免与根包的循环导入；根包 errors.go 不重复定义。
var ErrUnsupportedOperator = errors.BadRequest("UNSUPPORTED_OPERATOR")

// StructuredFilter 结构化过滤器。
type StructuredFilter struct {
	experimentalSubString bool
}

// NewStructuredFilter 创建过滤器（默认禁用实验性子串算子）。
func NewStructuredFilter() *StructuredFilter {
	return &StructuredFilter{}
}

// WithExperimentalSubString 开启 CONTAINS / STARTS WITH / ENDS WITH 算子发射
// （要求服务端启用对应实验特性，否则任务/请求将被服务端以 invalid_*_filter 拒绝）。
func (sf *StructuredFilter) WithExperimentalSubString(enabled bool) *StructuredFilter {
	sf.experimentalSubString = enabled
	return sf
}

// BuildSelectors 递归将 expr 转为过滤表达式并应用到 builder。
// AND 组逐条 Where；OR 组归并为单个括号表达式 Where（保持与其它条件 AND）。
func (sf StructuredFilter) BuildSelectors(builder *query.Builder, exprTree *paginationV1.FilterExpr) (*query.Builder, error) {
	if builder == nil {
		builder = query.NewQueryBuilder()
	}
	if exprTree == nil {
		return builder, nil
	}

	switch exprTree.GetType() {
	case paginationV1.ExprType_EXPR_TYPE_UNSPECIFIED:
		return builder, nil
	case paginationV1.ExprType_AND:
		for _, cond := range exprTree.GetConditions() {
			s, err := sf.buildCond(cond)
			if err != nil {
				return nil, err
			}
			builder.Where(s)
		}
		for _, g := range exprTree.GetGroups() {
			if _, err := sf.BuildSelectors(builder, g); err != nil {
				return nil, err
			}
		}
	case paginationV1.ExprType_OR:
		parts := make([]string, 0, len(exprTree.GetConditions())+len(exprTree.GetGroups()))
		for _, cond := range exprTree.GetConditions() {
			s, err := sf.buildCond(cond)
			if err != nil {
				return nil, err
			}
			if s != "" {
				parts = append(parts, s)
			}
		}
		for _, g := range exprTree.GetGroups() {
			sub := query.NewQueryBuilder()
			if _, err := sf.BuildSelectors(sub, g); err != nil {
				return nil, err
			}
			if f := sub.BuildFilter(); f != "" {
				parts = append(parts, "("+f+")")
			}
		}
		builder.Where(expr.Or(parts...))
	}

	return builder, nil
}

// buildCond 将单个 Condition 转为过滤表达式片段；无字段名返回空串（丢弃），
// 算子无对应语义时返回 ErrUnsupportedOperator。
func (sf StructuredFilter) buildCond(cond *paginationV1.FilterCondition) (string, error) {
	if cond == nil {
		return "", nil
	}
	field := strings.TrimSpace(cond.GetField())
	if field == "" {
		return "", nil
	}

	val := cond.GetValue()
	if val == "" && cond.GetJsonValue() != nil {
		val = pagination.StructValueToString(cond.GetJsonValue())
	}
	// ValueOneof / JsonValue 均未设置视为「未提供值」（proto3 oneof unset ≠ 空串），
	// 值型算子直接丢弃条件；显式空串（ValueOneof 设为 ""）仍是合法字面量。
	valueSet := cond.GetValueOneof() != nil || cond.GetJsonValue() != nil
	values := cond.GetValues()

	switch cond.GetOp() {
	case paginationV1.Operator_EQ, paginationV1.Operator_EXACT, paginationV1.Operator_IEXACT:
		if !valueSet {
			return "", nil
		}
		return expr.Equal(field, val), nil
	case paginationV1.Operator_NEQ:
		if !valueSet {
			return "", nil
		}
		return expr.NotEqual(field, val), nil
	case paginationV1.Operator_IN:
		return expr.In(field, scalarList(val, values)), nil
	case paginationV1.Operator_NIN:
		return expr.NotIn(field, scalarList(val, values)), nil
	case paginationV1.Operator_GT:
		if !valueSet {
			return "", nil
		}
		return expr.GreaterThan(field, val), nil
	case paginationV1.Operator_GTE:
		if !valueSet {
			return "", nil
		}
		return expr.GreaterOrEqual(field, val), nil
	case paginationV1.Operator_LT:
		if !valueSet {
			return "", nil
		}
		return expr.LessThan(field, val), nil
	case paginationV1.Operator_LTE:
		if !valueSet {
			return "", nil
		}
		return expr.LessOrEqual(field, val), nil
	case paginationV1.Operator_BETWEEN:
		start, end, ok := rangeBounds(val, values)
		if !ok {
			return "", nil
		}
		return expr.Between(field, start, end), nil
	case paginationV1.Operator_IS_NULL:
		return expr.IsNull(field), nil
	case paginationV1.Operator_IS_NOT_NULL:
		return expr.IsNotNull(field), nil
	case paginationV1.Operator_EXISTS:
		return expr.Exists(field), nil
	case paginationV1.Operator_CONTAINS, paginationV1.Operator_ICONTAINS:
		if strings.TrimSpace(val) == "" {
			return "", nil
		}
		if !sf.experimentalSubString {
			return "", sf.unsupported(cond.GetOp())
		}
		// Meilisearch 的 CONTAINS 对字符串比较大小写不敏感，I 变体同义。
		return expr.QuoteAttr(field) + " CONTAINS " + expr.QuoteString(val), nil
	case paginationV1.Operator_STARTS_WITH, paginationV1.Operator_ISTARTS_WITH:
		if strings.TrimSpace(val) == "" {
			return "", nil
		}
		if !sf.experimentalSubString {
			return "", sf.unsupported(cond.GetOp())
		}
		return expr.QuoteAttr(field) + " STARTS WITH " + expr.QuoteString(val), nil
	case paginationV1.Operator_ENDS_WITH, paginationV1.Operator_IENDS_WITH:
		if strings.TrimSpace(val) == "" {
			return "", nil
		}
		if !sf.experimentalSubString {
			return "", sf.unsupported(cond.GetOp())
		}
		return expr.QuoteAttr(field) + " ENDS WITH " + expr.QuoteString(val), nil
	case paginationV1.Operator_LIKE,
		paginationV1.Operator_ILIKE,
		paginationV1.Operator_NOT_LIKE,
		paginationV1.Operator_REGEXP,
		paginationV1.Operator_IREGEXP,
		paginationV1.Operator_JSON_CONTAINS,
		paginationV1.Operator_ARRAY_CONTAINS,
		paginationV1.Operator_SEARCH:
		// Meilisearch 无通配/正则/JSON 路径过滤语义；SEARCH 应走检索入口的 q 参数。
		return "", sf.unsupported(cond.GetOp())
	default:
		if val != "" {
			return expr.Equal(field, val), nil
		}
		return "", nil
	}
}

// unsupported 返回带算子名的 ErrUnsupportedOperator。
func (sf StructuredFilter) unsupported(op paginationV1.Operator) error {
	return fmt.Errorf("%w: operator %s has no Meilisearch filter equivalent", ErrUnsupportedOperator, op.String())
}

// scalarList 归一 IN/NIN 的值列表：优先 Values，回退逗号分隔的 Value。
func scalarList(val string, values []string) []any {
	if len(values) > 0 {
		out := make([]any, 0, len(values))
		for _, v := range values {
			out = append(out, v)
		}
		return out
	}
	if strings.TrimSpace(val) == "" {
		return nil
	}
	parts := strings.Split(val, ",")
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// rangeBounds 归一 BETWEEN 的两端：优先 Values[0..1]，回退逗号分隔的 Value。
func rangeBounds(val string, values []string) (string, string, bool) {
	if len(values) >= 2 {
		return values[0], values[1], true
	}
	parts := strings.Split(val, ",")
	if len(parts) == 2 {
		return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), true
	}
	return "", "", false
}
