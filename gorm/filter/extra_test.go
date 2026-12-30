package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"gorm.io/gorm"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestGormFilterProcessor_AllOperators(t *testing.T) {
	db := openTestDB(t)
	poc := NewProcessor()
	cases := []struct {
		op     paginationV1.Operator
		field  string
		value  string
		values []string
	}{
		{paginationV1.Operator_EQ, "name", "alice", nil},
		{paginationV1.Operator_NEQ, "name", "bob", nil},
		{paginationV1.Operator_GTE, "age", "18", nil},
		{paginationV1.Operator_GT, "age", "18", nil},
		{paginationV1.Operator_LTE, "age", "65", nil},
		{paginationV1.Operator_LT, "age", "65", nil},
		{paginationV1.Operator_IN, "status", "", []string{"a", "b"}},
		{paginationV1.Operator_NIN, "status", "", []string{"c", "d"}},
		{paginationV1.Operator_BETWEEN, "age", "", []string{"18", "65"}},
		{paginationV1.Operator_IS_NULL, "deleted_at", "", nil},
		{paginationV1.Operator_IS_NOT_NULL, "deleted_at", "", nil},
		{paginationV1.Operator_CONTAINS, "name", "ali", nil},
		{paginationV1.Operator_ICONTAINS, "name", "ali", nil},
		{paginationV1.Operator_STARTS_WITH, "name", "a", nil},
		{paginationV1.Operator_ISTARTS_WITH, "name", "a", nil},
		{paginationV1.Operator_ENDS_WITH, "name", "e", nil},
		{paginationV1.Operator_IENDS_WITH, "name", "e", nil},
		{paginationV1.Operator_EXACT, "name", "alice", nil},
		{paginationV1.Operator_IEXACT, "name", "alice", nil},
		{paginationV1.Operator_REGEXP, "name", "^a", nil},
		{paginationV1.Operator_IREGEXP, "name", "^a", nil},
		{paginationV1.Operator_SEARCH, "name", "alice", nil},
	}

	for _, tc := range cases {
		sql := sqlFor(t, db, func(tx *gorm.DB) *gorm.DB {
			return poc.Process(tx, tc.op, tc.field, tc.value, tc.values)
		})
		assert.NotEmpty(t, sql, "op=%s", tc.op)
	}

	assert.NotEmpty(t, sqlFor(t, db, func(tx *gorm.DB) *gorm.DB {
		return poc.DatePart(tx, "created_at", "2026")
	}))
	assert.NotEmpty(t, sqlFor(t, db, func(tx *gorm.DB) *gorm.DB {
		return poc.Jsonb(tx, "meta", "val")
	}))
}
