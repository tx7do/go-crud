package qdrant

import (
	"testing"

	qdrant "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ─────────────────────────────────────────────────────────────────────────────
// payload.go 边界分支的离线单测（纯反射路径，不经网络）。
// ─────────────────────────────────────────────────────────────────────────────

// innerSt 被跳过的结构体字段类型。
type innerSt struct {
	A int
}

// weirdEntity 载荷能力边界的实体：各类不可表达的字段均应被静默跳过。
type weirdEntity struct {
	ID    int64
	Slug  string         `json:"-"` // 显式忽略
	Tags  map[int]string // 非字符串键 map → 跳过
	Inner innerSt        // 结构体字段 → 跳过
	Stub  func()         // 函数字段 → 跳过
	NPtr  *innerSt       // nil 指针 → 跳过
	OK    []string       // 字符串切片 → 进载荷
}

func TestPayloadFromEntity_UnsupportedFieldsSkipped(t *testing.T) {
	pm, err := payloadFromEntity(&weirdEntity{
		ID:   1,
		OK:   []string{"a", "b"},
		NPtr: nil,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, pm["ID"])
	require.Len(t, pm["OK"], 2)
	assert.NotContains(t, pm, "Slug")
	assert.NotContains(t, pm, "Tags")
	assert.NotContains(t, pm, "Inner")
	assert.NotContains(t, pm, "Stub")
	assert.NotContains(t, pm, "NPtr")
}

func TestPayloadFromEntity_NilEntity(t *testing.T) {
	_, err := payloadFromEntity((*weirdEntity)(nil))
	assert.ErrorIs(t, err, ErrPayloadConversion)

	_, err = payloadFromEntity(42) // 非结构体
	assert.ErrorIs(t, err, ErrPayloadConversion)
}

func TestPointFromEntity_NilEntity(t *testing.T) {
	_, err := pointFromEntity((*weirdEntity)(nil))
	assert.ErrorIs(t, err, ErrPayloadConversion)

	_, err = pointFromEntity(42)
	assert.ErrorIs(t, err, ErrPayloadConversion)
}

// idOnlyEntity 只有 ID 无向量字段（点组装必须报错）。
type idOnlyEntity struct {
	ID int64
}

// negIDEntity 负数 ID。
type negIDEntity struct {
	ID int64
}

// ptrIDEntity nil 指针 ID。
type ptrIDEntity struct {
	ID *int64
}

// boolIDEntity 不支持的 ID 字段类型。
type boolIDEntity struct {
	ID bool
}

// noIDEntity 无 ID 字段。
type noIDEntity struct {
	Name string
	Emb  []float32
}

// uintIDEntity 无符号 ID（支持）。
type uintIDEntity struct {
	ID  uint64
	Emb []float32
}

// ptrIDOkEntity 非空指针 ID（支持）。
type ptrIDOkEntity struct {
	ID  *int64
	Emb []float32
}

func TestPointFromEntity_IDFieldErrors(t *testing.T) {
	_, err := pointFromEntity(&idOnlyEntity{ID: 1})
	assert.ErrorIs(t, err, ErrInvalidRequest, "missing vector field must error")

	_, err = pointFromEntity(&negIDEntity{ID: -5})
	assert.ErrorIs(t, err, ErrInvalidPointID, "negative id must error")

	_, err = pointFromEntity(&ptrIDEntity{ID: nil})
	assert.ErrorIs(t, err, ErrInvalidPointID, "nil pointer id must error")

	_, err = pointFromEntity(&boolIDEntity{ID: true})
	assert.ErrorIs(t, err, ErrInvalidPointID, "unsupported id kind must error")

	_, err = pointFromEntity(&noIDEntity{Name: "n", Emb: []float32{1}})
	assert.ErrorIs(t, err, ErrInvalidPointID, "missing id field must error")
}

func TestPointFromEntity_IDFieldVariants(t *testing.T) {
	// 无符号 ID。
	pt, err := pointFromEntity(&uintIDEntity{ID: 7, Emb: []float32{1}})
	require.NoError(t, err)
	assert.EqualValues(t, 7, pt.GetId().GetNum())

	// 非空指针 ID 解引用。
	nine := int64(9)
	pt, err = pointFromEntity(&ptrIDOkEntity{ID: &nine, Emb: []float32{1}})
	require.NoError(t, err)
	assert.EqualValues(t, 9, pt.GetId().GetNum())
}

func TestEntityFromPayload_EmptyPayload(t *testing.T) {
	var dst docEntity
	// 空载荷直接放行（不触碰 dst）。
	assert.NoError(t, entityFromPayload(map[string]*qdrant.Value{}, &dst))
	assert.NoError(t, entityFromPayload(nil, &dst))
}
