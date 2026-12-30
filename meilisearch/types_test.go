package meilisearch

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeFacetDistribution(t *testing.T) {
	// 合法分布
	got := decodeFacetDistribution(json.RawMessage(`{"status":{"open":3,"closed":1}}`))
	require.NotNil(t, got)
	assert.Equal(t, map[string]map[string]int64{
		"status": {"open": 3, "closed": 1},
	}, got)

	// 空响应 → nil
	assert.Nil(t, decodeFacetDistribution(nil))
	assert.Nil(t, decodeFacetDistribution(json.RawMessage{}))

	// 非法 JSON → nil（不 panic）
	assert.Nil(t, decodeFacetDistribution(json.RawMessage("{bad")))
	assert.Nil(t, decodeFacetDistribution(json.RawMessage(`[1,2]`)))
}

func TestSearchResult_Fields(t *testing.T) {
	// SearchResult 结构承载语义断言（TotalIsExact 与 Facet 字段的组合行为见 repository_test）
	res := SearchResult[tEntity]{
		Total:        7,
		TotalIsExact: true,
	}
	assert.Equal(t, int64(7), res.Total)
	assert.True(t, res.TotalIsExact)
	assert.Nil(t, res.Items)
}
