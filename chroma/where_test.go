package chroma

// ChromaFilter 算子映射与 record 编解码的离线测试。

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/chroma/mixin"
)

func buildWhere(t *testing.T, conds ...*paginationV1.FilterCondition) (chroma.WhereFilter, chroma.WhereDocumentFilter, error) {
	t.Helper()
	return NewChromaFilter().BuildWhere(&paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: conds,
	})
}

func TestWhere_NativeOperators(t *testing.T) {
	// eq string
	w, wd, err := buildWhere(t, &paginationV1.FilterCondition{
		Field: "status", Op: paginationV1.Operator_EQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
	})
	require.NoError(t, err)
	assert.NotNil(t, w)
	assert.Nil(t, wd)

	// eq numeric passthrough
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{
		Field: "price", Op: paginationV1.Operator_EQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "42"},
	})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// neq
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{
		Field: "status", Op: paginationV1.Operator_NEQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "draft"},
	})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// gt / gte / lt / lte（数值）
	for _, op := range []paginationV1.Operator{paginationV1.Operator_GT, paginationV1.Operator_GTE, paginationV1.Operator_LT, paginationV1.Operator_LTE} {
		w, _, err = buildWhere(t, &paginationV1.FilterCondition{
			Field: "price", Op: op,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "10"},
		})
		require.NoError(t, err)
		assert.NotNil(t, w)
	}

	// in（多值）
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "tags", Op: paginationV1.Operator_IN, Values: []string{"a", "b"}})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// between → And(gte, lte)
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "price", Op: paginationV1.Operator_BETWEEN, Values: []string{"10", "99"}})
	require.NoError(t, err)
	assert.NotNil(t, w)
}

func TestWhere_DocumentOperators(t *testing.T) {
	// CONTAINS → WhereDocument 通道
	w, wd, err := buildWhere(t, &paginationV1.FilterCondition{
		Field: "document", Op: paginationV1.Operator_CONTAINS,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "hello"},
	})
	require.NoError(t, err)
	assert.Nil(t, w)
	assert.NotNil(t, wd)

	// SEARCH 同通道
	_, wd, err = buildWhere(t, &paginationV1.FilterCondition{
		Field: "document", Op: paginationV1.Operator_SEARCH,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "hello"},
	})
	require.NoError(t, err)
	assert.NotNil(t, wd)
}

func TestWhere_UnsupportedOperators(t *testing.T) {
	ops := []paginationV1.Operator{
		paginationV1.Operator_LIKE,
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
		paginationV1.Operator_ARRAY_CONTAINS,
	}
	for _, op := range ops {
		_, _, err := buildWhere(t, &paginationV1.FilterCondition{
			Field:      "title",
			Op:         op,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "x"},
		})
		assert.ErrorIs(t, err, ErrUnsupportedOperator, "operator %s should be unsupported", op)
	}
}

func TestWhere_EmptyInFailClosed(t *testing.T) {
	_, _, err := buildWhere(t, &paginationV1.FilterCondition{Field: "tags", Op: paginationV1.Operator_IN})
	assert.ErrorIs(t, err, ErrInvalidFilter)
}

func TestWhere_OrAcrossTypesFailClosed(t *testing.T) {
	// 元数据条件 OR 文档条件 → 不可表达
	_, _, err := NewChromaFilter().BuildWhere(&paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field: "status", Op: paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
			},
			{
				Field: "document", Op: paginationV1.Operator_CONTAINS,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "x"},
			},
		},
	})
	assert.ErrorIs(t, err, ErrInvalidFilter)
}

func TestWhere_OrSameType(t *testing.T) {
	// 同类型 OR 正常组合
	w, _, err := NewChromaFilter().BuildWhere(&paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field: "status", Op: paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
			},
			{
				Field: "status", Op: paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "pending"},
			},
		},
	})
	require.NoError(t, err)
	assert.NotNil(t, w)

	_, wd, err := NewChromaFilter().BuildWhere(&paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field: "document", Op: paginationV1.Operator_CONTAINS,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "a"},
			},
			{
				Field: "document", Op: paginationV1.Operator_CONTAINS,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "b"},
			},
		},
	})
	require.NoError(t, err)
	assert.NotNil(t, wd)
}

func TestWhere_NilAndDropped(t *testing.T) {
	w, wd, err := buildWhere(t, nil)
	require.NoError(t, err)
	assert.Nil(t, w)
	assert.Nil(t, wd)

	// 无字段名 → 丢弃
	w, wd, err = buildWhere(t, &paginationV1.FilterCondition{
		Op:         paginationV1.Operator_EQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "x"},
	})
	require.NoError(t, err)
	assert.Nil(t, w)
	assert.Nil(t, wd)
}

func TestEncodeDecodeEntity(t *testing.T) {
	ent := &cEntity{
		ID:       "doc-1",
		Title:    "hello",
		Status:   "open",
		Document: "doc text",
		Emb:      []float32{0.1, 0.2},
		TenantID: mixin.TenantID{TenantID: 7},
	}

	id, text, md, emb, err := encodeEntityAny(ent)
	require.NoError(t, err)
	assert.Equal(t, "doc-1", id)
	assert.Equal(t, "doc text", text)
	assert.Equal(t, "hello", md["title"])
	assert.Equal(t, int64(7), md["tenant_id"])
	assert.Equal(t, []float32{0.1, 0.2}, emb)

	// 解码往返
	back, err := decodeEntity[cEntity](id, text, md, emb)
	require.NoError(t, err)
	assert.Equal(t, ent.ID, back.ID)
	assert.Equal(t, ent.Title, back.Title)
	assert.Equal(t, ent.Document, back.Document)
	assert.Equal(t, ent.TenantID.TenantID, back.TenantID.TenantID)

	// 无 id → ErrInvalidRequest
	_, _, _, _, err = encodeEntityAny(&cEntity{Title: "no id"})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}
