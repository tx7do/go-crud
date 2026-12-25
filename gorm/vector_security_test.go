package gorm

import (
	"testing"

	"github.com/tx7do/go-crud/vector"
)

func TestCreateVectorIndex_NilClientAndDefaultMetric(t *testing.T) {
	var c *Client
	// 空度量应默认 MetricCosine，在 nil client 处返回 "db is nil" 而非 unsupported metric
	err := c.CreateVectorIndex("docs", "embedding", "")
	if err == nil || err.Error() != "db is nil" {
		t.Fatalf("expected 'db is nil' for nil client with default metric, got %v", err)
	}

	// 非法度量仍应报错
	err = c.CreateVectorIndex("docs", "embedding", vector.DistanceMetric("invalid"))
	if err == nil {
		t.Fatal("expected error for unsupported vector metric")
	}
}
