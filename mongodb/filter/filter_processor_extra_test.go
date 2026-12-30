package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/tx7do/go-crud/mongodb/query"
)

func TestFilterProcessorExtra(t *testing.T) {
	fp := NewProcessor()

	cases := []struct {
		name string
		fn   func(qb *query.Builder) *query.Builder
	}{
		{"In_JSONArray", func(qb *query.Builder) *query.Builder { return fp.In(qb, "status", `["a","b"]`, nil) }},
		{"In_EmptyJSONArray", func(qb *query.Builder) *query.Builder { return fp.In(qb, "status", `[]`, nil) }},
		{"In_CommaString", func(qb *query.Builder) *query.Builder { return fp.In(qb, "status", "a,b", nil) }},
		{"In_ValuesSlice", func(qb *query.Builder) *query.Builder { return fp.In(qb, "status", "", []any{"open", "closed"}) }},
		{"In_EmptyValues", func(qb *query.Builder) *query.Builder { return fp.In(qb, "status", "", nil) }},
		{"NotIn_JSONArray", func(qb *query.Builder) *query.Builder { return fp.NotIn(qb, "status", `["x","y"]`, nil) }},
		{"NotIn_EmptyJSONArray", func(qb *query.Builder) *query.Builder { return fp.NotIn(qb, "status", `[]`, nil) }},
		{"NotIn_CommaString", func(qb *query.Builder) *query.Builder { return fp.NotIn(qb, "status", "x,y", nil) }},
		{"NotIn_ValuesSlice", func(qb *query.Builder) *query.Builder { return fp.NotIn(qb, "status", "", []any{"deleted"}) }},
		{"Range_JSONArray", func(qb *query.Builder) *query.Builder { return fp.Range(qb, "price", `["1","9"]`, nil) }},
		{"Range_CommaString", func(qb *query.Builder) *query.Builder { return fp.Range(qb, "price", "10,50", nil) }},
		{"Range_ValuesSlice", func(qb *query.Builder) *query.Builder { return fp.Range(qb, "price", "", []any{10, 50}) }},
		{"Exact_String", func(qb *query.Builder) *query.Builder { return fp.Exact(qb, "name", "Alice") }},
		{"Exact_Int", func(qb *query.Builder) *query.Builder { return fp.Exact(qb, "age", 30) }},
		{"InsensitiveExact", func(qb *query.Builder) *query.Builder { return fp.InsensitiveExact(qb, "name", "alice") }},
		{"Contains", func(qb *query.Builder) *query.Builder { return fp.Contains(qb, "title", "go") }},
		{"InsensitiveContains", func(qb *query.Builder) *query.Builder { return fp.InsensitiveContains(qb, "title", "go") }},
		{"StartsWith", func(qb *query.Builder) *query.Builder { return fp.StartsWith(qb, "title", "go") }},
		{"InsensitiveStartsWith", func(qb *query.Builder) *query.Builder { return fp.InsensitiveStartsWith(qb, "title", "go") }},
		{"EndsWith", func(qb *query.Builder) *query.Builder { return fp.EndsWith(qb, "title", "go") }},
		{"InsensitiveEndsWith", func(qb *query.Builder) *query.Builder { return fp.InsensitiveEndsWith(qb, "title", "go") }},
		{"Regex", func(qb *query.Builder) *query.Builder { return fp.Regex(qb, "title", "^go") }},
		{"InsensitiveRegex", func(qb *query.Builder) *query.Builder { return fp.InsensitiveRegex(qb, "title", "^go") }},
		{"Search", func(qb *query.Builder) *query.Builder { return fp.Search(qb, "title", "golang") }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qb := query.NewQueryBuilder()
			assert.NotNil(t, tc.fn(qb))
		})
	}

	assert.Equal(t, "", fp.DatePartField("created_at", "YEAR"))
	assert.Equal(t, "", fp.JsonbField("meta", "key"))
}
