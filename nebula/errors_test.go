package nebula

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWrapError(t *testing.T) {
	assert.Nil(t, wrapError(nil, ErrRequestFailed))

	for _, msg := range []string{
		"Tag not existed",
		"vertex does not exist",
		"resource not found",
		"Space Not Found: demo",
	} {
		err := wrapError(errors.New(msg), ErrRequestFailed)
		assert.ErrorIs(t, err, ErrIndexNotFound, msg)
	}

	raw := errors.New("boom")
	assert.ErrorIs(t, wrapError(raw, ErrInsertDocument), ErrInsertDocument)
	assert.Equal(t, raw, wrapError(raw, nil))
}
