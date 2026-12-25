package clickhouse

import (
	"testing"

	"github.com/tx7do/go-crud/vector"
)

func TestBuildVectorSearchSQL_RejectsBacktickField(t *testing.T) {
	_, err := buildVectorSearchSQL("docs", "", &vector.Query{
		Field:  "embedding`, [0]) --",
		Vector: []float32{1, 2, 3},
		TopK:   5,
		Metric: vector.MetricCosine,
	})
	if err == nil {
		t.Fatal("expected error for vector field containing backtick")
	}
}
