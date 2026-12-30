package update

import (
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestBuildSetNullUpdater(t *testing.T) {
	assert.Nil(t, BuildSetNullUpdater(nil))

	fn := BuildSetNullUpdater([]string{"displayName", "bad;drop"})
	require.NotNil(t, fn)

	u := sql.Dialect(dialect.Postgres).Update("users")
	fn(u)
	q, _ := u.Query()
	assert.Contains(t, q, "display_name")
	assert.NotContains(t, q, "bad;drop")
}

func TestExtractJsonFieldKeyValues_WithProto(t *testing.T) {
	cond := &paginationV1.FilterCondition{
		Field:      "userName",
		Op:         paginationV1.Operator_EQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "o'reilly"},
		Values:     []string{"a"},
	}
	kvs := ExtractJsonFieldKeyValues(cond, []string{"field", "missing"}, true)
	assert.Equal(t, []string{"'field'", "'userName'"}, kvs)

	// nil & typed-nil handled
	assert.Nil(t, ExtractJsonFieldKeyValues(nil, []string{"field"}, false))
	var nilCond *paginationV1.FilterCondition
	assert.Nil(t, ExtractJsonFieldKeyValues(nilCond, []string{"field"}, false))
}

type fakeModifyBuilder struct {
	mods []func(*sql.UpdateBuilder)
}

func (f *fakeModifyBuilder) Modify(mods ...func(*sql.UpdateBuilder)) *fakeModifyBuilder {
	f.mods = append(f.mods, mods...)
	return f
}

func TestSetJsonNullAndValueBuilders(t *testing.T) {
	cond := &paginationV1.FilterCondition{Field: "title"}

	// invalid column name rejected
	assert.Nil(t, SetJsonNullFieldUpdateBuilder("bad;col", cond, []string{"json_path"}))
	assert.Nil(t, SetJsonFieldValueUpdateBuilder("bad;col", cond, []string{"field"}, false))

	// nil paths (json_path is unset)
	nullFn := SetJsonNullFieldUpdateBuilder("meta", cond, []string{"json_path"})
	require.NotNil(t, nullFn)
	u := sql.Dialect(dialect.Postgres).Update("users")
	nullFn(u)
	q, _ := u.Query()
	assert.Contains(t, q, "meta")

	valFn := SetJsonFieldValueUpdateBuilder("meta", cond, []string{"field"}, false)
	require.NotNil(t, valFn)
	u2 := sql.Dialect(dialect.Postgres).Update("users")
	valFn(u2)
	q2, _ := u2.Query()
	assert.Contains(t, q2, "jsonb_build_object")

	// ApplyNilFieldMask with valid mask
	b := &fakeModifyBuilder{}
	ApplyNilFieldMask(nil, &fieldmaskpb.FieldMask{Paths: []string{"json_path"}}, b)
	assert.Empty(t, b.mods)
	ApplyNilFieldMask(cond, &fieldmaskpb.FieldMask{Paths: []string{"json_path"}}, b)
	assert.NotEmpty(t, b.mods)
}
