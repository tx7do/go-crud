package field

import (
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestFieldUtilsExtra(t *testing.T) {
	NormalizeFieldMaskPaths(nil)
	NormalizeFieldMaskPaths(&fieldmaskpb.FieldMask{})

	fm := &fieldmaskpb.FieldMask{Paths: []string{"userName", "meta.key", "bad;drop"}}
	NormalizeFieldMaskPaths(fm)
	assert.Contains(t, fm.Paths, "user_name")
	assert.NotContains(t, fm.Paths, "bad;drop")

	assert.True(t, isSafeIdentPart("user_name"))
	assert.False(t, isSafeIdentPart("bad;drop"))
	assert.False(t, isSafeIdentPart(""))
	assert.True(t, isSafePath("user.name"))
	assert.False(t, isSafePath("user.bad;drop"))

	var selected []string
	ApplyFieldMaskSelect(func(cols ...string) { selected = cols }, nil)
	ApplyFieldMaskSelect(func(cols ...string) { selected = cols }, &fieldmaskpb.FieldMask{Paths: []string{"id", "name", "bad;drop"}})
	assert.Contains(t, selected, "id")
	assert.NotContains(t, selected, "bad;drop")

	s2 := sql.Dialect(dialect.Postgres).Select().From(sql.Table("items"))
	ApplyFieldMaskToBuilder(s2, &fieldmaskpb.FieldMask{Paths: []string{"id", "name"}})
	q2, _ := s2.Query()
	assert.Contains(t, q2, "id")
}
