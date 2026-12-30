package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/tx7do/go-crud/clickhouse/query"
)

func TestFilterProcessorExtra(t *testing.T) {
	poc := NewProcessor()

	qb := query.NewQueryBuilder("events", nil)
	assert.NotNil(t, poc.In(qb, "status", `["a","b"]`, nil))
	assert.NotNil(t, poc.In(qb, "status", `[]`, nil))
	assert.NotNil(t, poc.In(qb, "status", "a,b", nil))
	assert.NotNil(t, poc.NotIn(qb, "status", `["c","d"]`, nil))
	assert.NotNil(t, poc.NotIn(qb, "status", `[]`, nil))
	assert.NotNil(t, poc.NotIn(qb, "status", "c,d", nil))
	assert.NotNil(t, poc.Range(qb, "price", `["1","9"]`, nil))
	assert.NotNil(t, poc.Range(qb, "price", "10,50", nil))

	_ = poc.DatePartField("created_at", "YEAR")
	_ = poc.JsonbField("meta", "key")
}
