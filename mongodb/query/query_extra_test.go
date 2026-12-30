package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestQueryExtra(t *testing.T) {
	qb := NewQueryBuilder()
	qb.Where(bson.M{"status": "active"})
	qb.SetSkipLimit(10, 20)
	qb.SetTokenPagination("tok123", 15)
	qb.SetSort(bson.D{{Key: "name", Value: 1}})
	qb.SetProjection(bson.M{"name": 1})
	qb.AddStage(bson.D{{Key: "$match", Value: bson.M{"a": 1}}})

	f, lister, err := qb.BuildFind()
	require.NoError(t, err)
	assert.NotNil(t, f)
	require.NotNil(t, lister)

	var fo options.FindOptions
	for _, fn := range lister.List() {
		require.NoError(t, fn(&fo))
	}
	require.NotNil(t, fo.Skip)
	assert.Equal(t, int64(10), *fo.Skip)
	require.NotNil(t, fo.Limit)
	assert.Equal(t, int64(20), *fo.Limit)

	pipe := qb.BuildPipeline()
	assert.Len(t, pipe, 1)

	// nil filter branch
	emptyQB := NewQueryBuilder()
	emptyQB.filter = nil
	emptyQB.findOpts = nil
	assert.Nil(t, emptyQB.BuildPipeline())
	f2, lister2, err := emptyQB.BuildFind()
	require.NoError(t, err)
	assert.Equal(t, bson.M{}, f2)
	assert.NotNil(t, lister2)
}

func TestQueryUtils(t *testing.T) {
	assert.False(t, isValidIdentifier(""))
	assert.False(t, isValidIdentifier("   "))
	assert.True(t, isValidIdentifier("user_name"))
	assert.True(t, isValidIdentifier("`user_name`"))
	assert.False(t, isValidIdentifier("`bad-name`"))
	assert.False(t, isValidIdentifier("1abc"))

	assert.True(t, isValidCondition("a = 1"))
	assert.False(t, isValidCondition("a = 1; DROP"))
	assert.False(t, isValidCondition("a = 1 -- comment"))
}
