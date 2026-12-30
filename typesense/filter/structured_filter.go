// Package filter 将 paginationV1.FilterExpr 结构化过滤表达式转换为
// Typesense filter_by 表达式，并应用到 query.Builder。
//
// 算子映射约定（与 mongodb / meilisearch 模块对齐，取 native 交集）：
//
//	EQ / EXACT / IEXACT   → field := v        （精确匹配；Typesense 值比较本身大小写敏感）
//	LIKE / ILIKE / CONTAINS / ICONTAINS → field: v （词级模糊匹配，最近的模糊语义）
//	STARTS_WITH / ISTARTS_WITH → field := v*    （精确前缀匹配，值内 * 被剥离）
//	NEQ                   → field :!= v
//	IN / NIN              → field := [v1, v2] / field :!= [v1, v2]
//	GT / GTE / LT / LTE   → field :> v / >= / < / <=
//	BETWEEN               → field:[a..b]     （原生闭区间）
//	NOT_EXISTS            → :!field
//
// Typesense 无存在性 / NULL 过滤语义：IS_NULL / IS_NOT_NULL / EXISTS 返回
// ErrUnsupportedOperator；无后缀匹配与正则：ENDS_WITH / REGEXP / IREGEXP /
// JSON_CONTAINS / ARRAY_CONTAINS / SEARCH 同样明确报错不做静默降级；
// 全文关键词请走检索入口的 q 参数。DatePart 与 mongodb 模块一致被忽略。
// 空 IN（恒假）/ 空 NIN（恒真）在 Typesense 无矛盾表达式可借用，
// 返回 ErrInvalidFilter（fail-closed）。
package filter

import (
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/typesense/expr"
	"github.com/tx7do/go-crud/typesense/query"
)

// ErrUnsupportedOperator 过滤算子在本模块无 Typesense 对应语义。
// ErrInvalidFilter 过滤表达式非法（空 IN/NIN 等不可表达语义）。
// 两者定义于本包以避免与根包的循环导入；根包 errors.go 不重复定义。
var (
	ErrUnsupportedOperator = errors.BadRequest("UNSUPPORTED_OPERATOR")
	ErrInvalidFilter       = errors.BadRequest("INVALID_FILTER")
)

// StructuredFilter 结构化过滤器。
type StructuredFilter struct{}

// NewStructuredFilter 创建过滤器。
func NewStructuredFilter() *StructuredFilter {
	return &StructuredFilter{}
}

// BuildSelectors 递归将 exprTree 转为 filter_by 表达式并应用到 builder。
// AND 组逐条 Where；OR 组归并为单个括号表达式 Where（保持与其它条件 &&）。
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

// buildCond 将单个 Condition 转为 filter_by 片段；无字段名返回空串（丢弃），
// 算子无对应语义时返回 ErrUnsupportedOperator / ErrInvalidFilter。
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
	// 值型算子直接丢弃条件；显式空串仍是合法字面量。
	valueSet := cond.GetValueOneof() != nil || cond.GetJsonValue() != nil
	values := cond.GetValues()

	switch cond.GetOp() {
	case paginationV1.Operator_EQ, paginationV1.Operator_EXACT, paginationV1.Operator_IEXACT:
		if !valueSet {
			return "", nil
		}
		return expr.Equal(field, val), nil
	case paginationV1.Operator_LIKE,
		paginationV1.Operator_ILIKE,
		paginationV1.Operator_CONTAINS,
		paginationV1.Operator_ICONTAINS:
		if !valueSet || strings.TrimSpace(val) == "" {
			return "", nil
		}
		return expr.Fuzzy(field, val), nil
	case paginationV1.Operator_STARTS_WITH, paginationV1.Operator_ISTARTS_WITH:
		if !valueSet || strings.TrimSpace(val) == "" {
			return "", nil
		}
		return expr.Prefix(field, val), nil
	case paginationV1.Operator_NEQ:
		if !valueSet {
			return "", nil
		}
		return expr.NotEqual(field, val), nil
	case paginationV1.Operator_IN:
		lits, err := scalarList(val, values)
		if err != nil {
			return "", err
		}
		return expr.In(field, lits), nil
	case paginationV1.Operator_NIN:
		lits, err := scalarList(val, values)
		if err != nil {
			return "", err
		}
		return expr.NotIn(field, lits), nil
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
	case paginationV1.Operator_IS_NULL,
		paginationV1.Operator_IS_NOT_NULL,
		paginationV1.Operator_EXISTS,
		paginationV1.Operator_ENDS_WITH,
		paginationV1.Operator_IENDS_WITH,
		paginationV1.Operator_REGEXP,
		paginationV1.Operator_IREGEXP,
		paginationV1.Operator_JSON_CONTAINS,
		paginationV1.Operator_ARRAY_CONTAINS,
		paginationV1.Operator_SEARCH:
		// Typesense 无存在性/NULL/后缀/正则/JSON 路径过滤语义；
		// SEARCH 应走检索入口的 q 参数。
		return "", sf.unsupported(cond.GetOp())
	default:
		if valueSet && val != "" {
			return expr.Equal(field, val), nil
		}
		return "", nil
	}
}

// unsupported 返回带算子名的 ErrUnsupportedOperator。
func (sf StructuredFilter) unsupported(op paginationV1.Operator) error {
	return fmt.Errorf("%w: operator %s has no Typesense filter equivalent", ErrUnsupportedOperator, op.String())
}

// scalarList 归一 IN/NIN 的值列表：优先 Values，回退逗号分隔的 Value。
// 空列表不可表达恒假/恒真（fail-closed）→ ErrInvalidFilter。
func scalarList(val string, values []string) ([]any, error) {
	out := make([]any, 0, len(values))
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	if len(out) == 0 && strings.TrimSpace(val) != "" {
		for _, p := range strings.Split(val, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: empty IN/NIN list is not expressible in Typesense filter_by", ErrInvalidFilter)
	}
	return out, nil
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
