package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/tx7do/go-crud/clickhouse/query"
)

func TestFieldSelectorAndNormalizeMask(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder("events", nil)
	qb, err := fs.BuildSelector(qb, []string{"id", "name", "bad;drop"})
	require.NoError(t, err)
	sql, _ := qb.Build()
	assert.Contains(t, sql, "`id`")

	NormalizeFieldMaskPaths(nil)
	NormalizeFieldMaskPaths(&fieldmaskpb.FieldMask{})
	fm := &fieldmaskpb.FieldMask{Paths: []string{"id", "user.name", "bad;drop"}}
	NormalizeFieldMaskPaths(fm)
	assert.Contains(t, fm.Paths, "`id`")
}
