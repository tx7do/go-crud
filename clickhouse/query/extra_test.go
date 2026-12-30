package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestQueryBuilderExtra(t *testing.T) {
	qb := NewQueryBuilder("events", nil).
		WithTableName("logs").
		WithLogger(nil).
		Join("INNER JOIN", "users u", "u.id = logs.user_id").
		With("cte AS (SELECT 1)").
		Union("SELECT * FROM archive").
		ArrayJoin("tags").
		Format("JSONEachRow").
		OrderBy("created_at", true).
		LimitBy(1, "user_id")

	assert.Equal(t, "logs", qb.TableName())
	sql, _ := qb.Build()
	assert.Contains(t, sql, "logs")
	assert.Contains(t, sql, "LIMIT 1 BY")

	w, args := qb.BuildWhereParam()
	assert.Empty(t, w)
	assert.Empty(t, args)

	qb.logDebug("debug message")
	assert.False(t, isValidIdentifier("`bad-name`"))
	assert.True(t, isValidIdentifier("`good_name`"))
}
