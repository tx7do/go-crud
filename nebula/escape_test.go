package nebula

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuoteIdent(t *testing.T) {
	assert.Equal(t, "", QuoteIdent(""))
	assert.Equal(t, "user_profile", QuoteIdent("user_profile"))
	assert.Equal(t, "`my-tag`", QuoteIdent("my-tag"))
	assert.Equal(t, "`ab`", QuoteIdent("a`b"))
	assert.Equal(t, "abc", QuoteIdent("a\nb\rc\t"))
}

func TestQuoteStringAndVID(t *testing.T) {
	assert.Equal(t, "'hello'", QuoteString("hello"))
	assert.Equal(t, `'a\'b\\c'`, QuoteString(`a'b\c`))
	assert.Equal(t, "'ab'", QuoteString("a\nb\r"))
	assert.Equal(t, "'v1'", QuoteVID("v1"))
}

func TestFormatScalarAndValue(t *testing.T) {
	assert.False(t, isSafeIdent(""))
	assert.Equal(t, "''", FormatScalar(""))
	assert.Equal(t, "true", FormatScalar("true"))
	assert.Equal(t, "false", FormatScalar("false"))
	assert.Equal(t, "42", FormatScalar("42"))
	assert.Equal(t, "3.14", FormatScalar("3.14"))
	assert.Equal(t, "'abc'", FormatScalar("abc"))

	assert.Equal(t, "''", FormatValue(nil))
	assert.Equal(t, "'hi'", FormatValue("hi"))
	assert.Equal(t, "true", FormatValue(true))
	assert.Equal(t, "false", FormatValue(false))
	assert.Equal(t, "7", FormatValue(int(7)))
	assert.Equal(t, "1", FormatValue(int8(1)))
	assert.Equal(t, "2", FormatValue(int16(2)))
	assert.Equal(t, "3", FormatValue(int32(3)))
	assert.Equal(t, "8", FormatValue(int64(8)))
	assert.Equal(t, "4", FormatValue(uint(4)))
	assert.Equal(t, "5", FormatValue(uint8(5)))
	assert.Equal(t, "6", FormatValue(uint16(6)))
	assert.Equal(t, "7", FormatValue(uint32(7)))
	assert.Equal(t, "9", FormatValue(uint64(9)))
	assert.Equal(t, "1.25", FormatValue(float32(1.25)))
	assert.Equal(t, "1.5", FormatValue(float64(1.5)))
	assert.Equal(t, "'[1 2]'", FormatValue([]int{1, 2}))
}

func TestAtoiDefault(t *testing.T) {
	n, err := atoiDefault("", 9669)
	require.NoError(t, err)
	assert.Equal(t, 9669, n)

	n, err = atoiDefault("9670", 9669)
	require.NoError(t, err)
	assert.Equal(t, 9670, n)

	_, err = atoiDefault("abc", 9669)
	assert.Error(t, err)
}
