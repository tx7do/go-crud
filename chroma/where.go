// FilterExpr → chroma where 的结构化过滤适配。
//
// 算子映射约定（与 mongodb / meilisearch / typesense 模块对齐，取 native 交集）：
//
//	EQ / EXACT / IEXACT / NEQ  → $eq / $ne（标量类型感知：string/int/float/bool）
//	GT / GTE / LT / LTE        → $gt / $gte / $lt / $lte（数值）
//	IN                         → $in
//	BETWEEN                    → $gte && $lte（And 组合）
//	CONTAINS / ICONTAINS / SEARCH → WhereDocument $contains（文档文本子串）
//
// Chroma 的元数据过滤（where）与文档文本过滤（where_document）是两个独立
// 参数，服务端按 AND 组合；BuildWhere 同时输出两者。跨类型 OR（如
// `status = open OR title CONTAINS x`）不可表达 → ErrInvalidFilter。
//
// chroma-go 未暴露 $nin / $exists / 正则 / 前后缀匹配构建器：NIN / IS_NULL /
// IS_NOT_NULL / EXISTS / NOT_CONTAINS / STARTS_WITH / ENDS_WITH / REGEXP /
// LIKE / JSON_CONTAINS / ARRAY_CONTAINS 一律返回 ErrUnsupportedOperator，
// 不做静默降级。DatePart 与 mongodb 模块一致被忽略。
package chroma

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/tx7do/go-wind/errors"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/pagination"
)

// ErrUnsupportedOperator 过滤算子在本模块无 Chroma 对应语义。
// ErrInvalidFilter 过滤表达式非法（空 IN 列表、跨类型 OR 等）。
// 两者定义于本包以避免与根包的循环导入；根包 errors.go 不重复定义。
var (
	ErrUnsupportedOperator = errors.BadRequest("UNSUPPORTED_OPERATOR")
	ErrInvalidFilter       = errors.BadRequest("INVALID_FILTER")
)

// ChromaFilter 结构化过滤器（无状态）。
type ChromaFilter struct{}

// NewChromaFilter 创建过滤器。
func NewChromaFilter() *ChromaFilter {
	return &ChromaFilter{}
}

// BuildWhere 递归将 FilterExpr 转为（元数据 where, 文档 where_document）。
// AND 组分别用 And / AndDocument 合并（服务端对两参数按 AND 组合）；
// 跨类型 OR 不可表达，返回 ErrInvalidFilter。
func (cf ChromaFilter) BuildWhere(exprTree *paginationV1.FilterExpr) (chroma.WhereClause, chroma.WhereDocumentFilter, error) {
	if exprTree == nil {
		return nil, nil, nil
	}
	w, wd, err := cf.buildGroup(exprTree)
	if err != nil {
		return nil, nil, err
	}
	return w, wd, nil
}

// buildGroup 递归构建单个表达式组。
func (cf ChromaFilter) buildGroup(exprTree *paginationV1.FilterExpr) (chroma.WhereClause, chroma.WhereDocumentFilter, error) {
	if exprTree == nil {
		return nil, nil, nil
	}

	switch exprTree.GetType() {
	case paginationV1.ExprType_EXPR_TYPE_UNSPECIFIED:
		return nil, nil, nil

	case paginationV1.ExprType_AND:
		var metaClauses []chroma.WhereClause
		var docClauses []chroma.WhereDocumentFilter

		appendMeta := func(w chroma.WhereClause) { metaClauses = append(metaClauses, w) }
		appendDoc := func(w chroma.WhereDocumentFilter) { docClauses = append(docClauses, w) }

		for _, cond := range exprTree.GetConditions() {
			w, wd, err := cf.buildCond(cond)
			if err != nil {
				return nil, nil, err
			}
			if w != nil {
				appendMeta(w)
			}
			if wd != nil {
				appendDoc(wd)
			}
		}
		for _, g := range exprTree.GetGroups() {
			w, wd, err := cf.buildGroup(g)
			if err != nil {
				return nil, nil, err
			}
			if w != nil {
				appendMeta(w)
			}
			if wd != nil {
				appendDoc(wd)
			}
		}

		var where chroma.WhereClause
		var whereDoc chroma.WhereDocumentFilter
		switch len(metaClauses) {
		case 0:
		case 1:
			where = metaClauses[0]
		default:
			where = chroma.And(metaClauses...)
		}
		switch len(docClauses) {
		case 0:
		case 1:
			whereDoc = docClauses[0]
		default:
			whereDoc = chroma.AndDocument(docClauses...)
		}
		return where, whereDoc, nil

	case paginationV1.ExprType_OR:
		var metaClauses []chroma.WhereClause
		var docClauses []chroma.WhereDocumentFilter

		for _, cond := range exprTree.GetConditions() {
			w, wd, err := cf.buildCond(cond)
			if err != nil {
				return nil, nil, err
			}
			if w != nil {
				metaClauses = append(metaClauses, w)
			}
			if wd != nil {
				docClauses = append(docClauses, wd)
			}
		}
		for _, g := range exprTree.GetGroups() {
			w, wd, err := cf.buildGroup(g)
			if err != nil {
				return nil, nil, err
			}
			if w != nil {
				metaClauses = append(metaClauses, w)
			}
			if wd != nil {
				docClauses = append(docClauses, wd)
			}
		}

		// 跨类型 OR（元数据条件与文档条件并存）不可表达 → fail-closed
		if len(metaClauses) > 0 && len(docClauses) > 0 {
			return nil, nil, fmt.Errorf("%w: OR across metadata and document conditions is not expressible in chroma", ErrInvalidFilter)
		}

		switch {
		case len(metaClauses) == 1:
			return metaClauses[0], nil, nil
		case len(metaClauses) > 1:
			return chroma.Or(metaClauses...), nil, nil
		case len(docClauses) == 1:
			return nil, docClauses[0], nil
		case len(docClauses) > 1:
			return nil, chroma.OrDocument(docClauses...), nil
		}
		return nil, nil, nil
	}
	return nil, nil, nil
}

// buildCond 将单个 Condition 转为（元数据条件 | 文档条件）；无字段名返回空。
func (cf ChromaFilter) buildCond(cond *paginationV1.FilterCondition) (chroma.WhereClause, chroma.WhereDocumentFilter, error) {
	if cond == nil {
		return nil, nil, nil
	}
	field := strings.TrimSpace(cond.GetField())
	if field == "" {
		return nil, nil, nil
	}

	val := cond.GetValue()
	if val == "" && cond.GetJsonValue() != nil {
		val = pagination.StructValueToString(cond.GetJsonValue())
	}
	valueSet := cond.GetValueOneof() != nil || cond.GetJsonValue() != nil
	values := cond.GetValues()

	switch cond.GetOp() {
	case paginationV1.Operator_EQ, paginationV1.Operator_EXACT, paginationV1.Operator_IEXACT:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := eqFilter(field, val)
		return w, nil, err
	case paginationV1.Operator_NEQ:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := eqFilterNot(field, val)
		return w, nil, err
	case paginationV1.Operator_IN:
		lits := scalarList(val, values)
		if len(lits) == 0 {
			return nil, nil, fmt.Errorf("%w: empty IN list is not expressible in chroma where", ErrInvalidFilter)
		}
		return inFilter(field, lits), nil, nil
	case paginationV1.Operator_GT:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := cmpFilter(field, chroma.GreaterThanOperator, val)
		return w, nil, err
	case paginationV1.Operator_GTE:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := cmpFilter(field, chroma.GreaterThanOrEqualOperator, val)
		return w, nil, err
	case paginationV1.Operator_LT:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := cmpFilter(field, chroma.LessThanOperator, val)
		return w, nil, err
	case paginationV1.Operator_LTE:
		if !valueSet {
			return nil, nil, nil
		}
		w, err := cmpFilter(field, chroma.LessThanOrEqualOperator, val)
		return w, nil, err
	case paginationV1.Operator_BETWEEN:
		start, end, ok := rangeBounds(val, values)
		if !ok {
			return nil, nil, nil
		}
		lo, err := cmpFilter(field, chroma.GreaterThanOrEqualOperator, start)
		if err != nil {
			return nil, nil, err
		}
		hi, err := cmpFilter(field, chroma.LessThanOrEqualOperator, end)
		if err != nil {
			return nil, nil, err
		}
		return chroma.And(lo, hi), nil, nil
	case paginationV1.Operator_CONTAINS, paginationV1.Operator_ICONTAINS, paginationV1.Operator_SEARCH:
		if strings.TrimSpace(val) == "" {
			return nil, nil, nil
		}
		// 文档文本子串匹配（独立 where_document 参数）
		return nil, chroma.Contains(val), nil
	case paginationV1.Operator_LIKE,
		paginationV1.Operator_ILIKE,
		paginationV1.Operator_NOT_LIKE,
		paginationV1.Operator_NIN,
		paginationV1.Operator_IS_NULL,
		paginationV1.Operator_IS_NOT_NULL,
		paginationV1.Operator_EXISTS,
		paginationV1.Operator_STARTS_WITH,
		paginationV1.Operator_ISTARTS_WITH,
		paginationV1.Operator_ENDS_WITH,
		paginationV1.Operator_IENDS_WITH,
		paginationV1.Operator_REGEXP,
		paginationV1.Operator_IREGEXP,
		paginationV1.Operator_JSON_CONTAINS,
		paginationV1.Operator_ARRAY_CONTAINS:
		// chroma-go 未暴露 $nin / $exists / 正则 / 前后缀匹配构建器；
		// LIKE 应走向量语义检索（SearchByVector）。
		return nil, nil, cf.unsupported(cond.GetOp())
	default:
		if valueSet && val != "" {
			w, err := eqFilter(field, val)
			return w, nil, err
		}
		return nil, nil, nil
	}
}

func (cf ChromaFilter) unsupported(op paginationV1.Operator) error {
	return fmt.Errorf("%w: operator %s has no chroma where equivalent", ErrUnsupportedOperator, op.String())
}

// scalarValue 标量类型感知：数值字符串 → int64/float64，布尔 → bool，其余字符串。
func scalarValue(v string) any {
	t := strings.TrimSpace(v)
	if t == "true" {
		return true
	}
	if t == "false" {
		return false
	}
	if n, err := strconv.ParseInt(t, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(t, 64); err == nil {
		return f
	}
	return v
}

// eqFilter 生成 $eq。
func eqFilter(field string, val string) (chroma.WhereClause, error) {
	sv := scalarValue(val)
	switch t := sv.(type) {
	case string:
		return chroma.EqString(chroma.Key(field), t), nil
	case int64:
		return chroma.EqInt(chroma.Key(field), int(t)), nil
	case float64:
		return chroma.EqFloat(chroma.Key(field), float32(t)), nil
	case bool:
		return chroma.EqBool(chroma.Key(field), t), nil
	}
	return nil, fmt.Errorf("%w: unsupported eq value %q", ErrInvalidFilter, val)
}

// eqFilterNot 生成 $ne。
func eqFilterNot(field string, val string) (chroma.WhereClause, error) {
	sv := scalarValue(val)
	switch t := sv.(type) {
	case string:
		return chroma.NotEqString(chroma.Key(field), t), nil
	case int64:
		return chroma.NotEqInt(chroma.Key(field), int(t)), nil
	case float64:
		return chroma.NotEqFloat(chroma.Key(field), float32(t)), nil
	case bool:
		return chroma.NotEqBool(chroma.Key(field), t), nil
	}
	return nil, fmt.Errorf("%w: unsupported neq value %q", ErrInvalidFilter, val)
}

// cmpFilter 生成数值比较（$gt/$gte/$lt/$lte）。
func cmpFilter(field string, op chroma.WhereFilterOperator, val string) (chroma.WhereClause, error) {
	sv := scalarValue(val)
	switch t := sv.(type) {
	case int64:
		switch op {
		case chroma.GreaterThanOperator:
			return chroma.GtInt(chroma.Key(field), int(t)), nil
		case chroma.GreaterThanOrEqualOperator:
			return chroma.GteInt(chroma.Key(field), int(t)), nil
		case chroma.LessThanOperator:
			return chroma.LtInt(chroma.Key(field), int(t)), nil
		case chroma.LessThanOrEqualOperator:
			return chroma.LteInt(chroma.Key(field), int(t)), nil
		}
	case float64:
		switch op {
		case chroma.GreaterThanOperator:
			return chroma.GtFloat(chroma.Key(field), float32(t)), nil
		case chroma.GreaterThanOrEqualOperator:
			return chroma.GteFloat(chroma.Key(field), float32(t)), nil
		case chroma.LessThanOperator:
			return chroma.LtFloat(chroma.Key(field), float32(t)), nil
		case chroma.LessThanOrEqualOperator:
			return chroma.LteFloat(chroma.Key(field), float32(t)), nil
		}
	}
	return nil, fmt.Errorf("%w: comparison requires a numeric value, got %q", ErrInvalidFilter, val)
}

// inFilter 生成 $in（标量列表类型感知；混合类型列表统一字符串化降级）。
func inFilter(field string, values []any) chroma.WhereClause {
	allString := true
	allInt := true
	allFloat := true
	for _, v := range values {
		switch v.(type) {
		case string:
			allInt, allFloat = false, false
		case int64, int:
			allString, allFloat = false, false
		case float64, float32:
			allString, allInt = false, false
		default:
			allString, allInt, allFloat = false, false, false
		}
	}
	if allString && len(values) > 0 {
		strs := make([]string, 0, len(values))
		for _, v := range values {
			strs = append(strs, v.(string))
		}
		return chroma.InString(chroma.Key(field), strs...)
	}
	if allInt && len(values) > 0 {
		ints := make([]int, 0, len(values))
		for _, v := range values {
			switch t := v.(type) {
			case int64:
				ints = append(ints, int(t))
			case int:
				ints = append(ints, t)
			}
		}
		return chroma.InInt(chroma.Key(field), ints...)
	}
	if allFloat && len(values) > 0 {
		fs := make([]float32, 0, len(values))
		for _, v := range values {
			switch t := v.(type) {
			case float64:
				fs = append(fs, float32(t))
			case float32:
				fs = append(fs, t)
			}
		}
		return chroma.InFloat(chroma.Key(field), fs...)
	}
	// 混合类型：统一字符串化（防御性降级）
	strs := make([]string, 0, len(values))
	for _, v := range values {
		strs = append(strs, fmt.Sprintf("%v", v))
	}
	return chroma.InString(chroma.Key(field), strs...)
}

// scalarList 归一 IN 的值列表：优先 Values，回退逗号分隔的 Value。
func scalarList(val string, values []string) []any {
	out := make([]any, 0, len(values))
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, scalarValue(v))
		}
	}
	if len(out) == 0 && strings.TrimSpace(val) != "" {
		for _, p := range strings.Split(val, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, scalarValue(p))
			}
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
