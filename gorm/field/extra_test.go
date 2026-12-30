package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"gorm.io/gorm"
)

func TestBuildSelectorAndNormalizeFieldMaskPaths(t *testing.T) {
	fs := NewFieldSelector()
	fn, err := fs.BuildSelector(nil)
	require.NoError(t, err)
	assert.Nil(t, fn)

	fn, err = fs.BuildSelector([]string{"id", "name", "bad;drop"})
	require.NoError(t, err)
	require.NotNil(t, fn)

	assert.Nil(t, fn(nil))
	db := &gorm.DB{Config: &gorm.Config{}, Statement: &gorm.Statement{}}
	assert.NotNil(t, fn(db))

	NormalizeFieldMaskPaths(nil)
	NormalizeFieldMaskPaths(&fieldmaskpb.FieldMask{})
	fm := &fieldmaskpb.FieldMask{Paths: []string{"id", "bad;drop", "user.name"}}
	NormalizeFieldMaskPaths(fm)
	assert.Contains(t, fm.Paths, "`id`")
	assert.Contains(t, fm.Paths, "`user`.`name`")
}
