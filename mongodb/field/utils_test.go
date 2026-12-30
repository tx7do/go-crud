package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestNormalizeFieldMaskPaths(t *testing.T) {
	NormalizeFieldMaskPaths(nil)
	NormalizeFieldMaskPaths(&fieldmaskpb.FieldMask{})

	fm := &fieldmaskpb.FieldMask{Paths: []string{"user.name", "bad;drop", "*", ""}}
	NormalizeFieldMaskPaths(fm)
	assert.Contains(t, fm.Paths, "user.name")
	assert.Contains(t, fm.Paths, "*")
	assert.NotContains(t, fm.Paths, "bad;drop")
}
