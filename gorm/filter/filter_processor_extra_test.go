package filter

import (
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestProcessor_DatePartAndAllowlist(t *testing.T) {
	if !IsValidDatePartString("year") || !IsValidDatePartString("MONTH") {
		t.Fatal("expected year/MONTH to be valid date parts")
	}
	// 回归测试：任意字母串（如 DROP）不再被误判为合法 DatePart
	if IsValidDatePartString("DROP") || IsValidDatePartString("") {
		t.Fatal("arbitrary string should be rejected by IsValidDatePartString")
	}

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{DryRun: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	p := NewProcessor()

	tx := p.DatePart(db.Session(&gorm.Session{DryRun: true}).Table("events"), "year", "created_at")
	sqlStr := tx.ToSQL(func(tx *gorm.DB) *gorm.DB { return tx.Find(&[]struct{}{}) })
	// 回归测试：EXTRACT(YEAR FROM created_at) 不应带单引号
	if !strings.Contains(sqlStr, "EXTRACT(YEAR FROM created_at)") || strings.Contains(sqlStr, "'YEAR'") {
		t.Fatalf("unexpected DatePart SQL: %s", sqlStr)
	}
}

func TestProcessor_BuildExpressionAndOperators(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{DryRun: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	p := NewProcessor()

	cases := []struct {
		op     paginationV1.Operator
		field  string
		value  string
		values []string
		wantOK bool
	}{
		{paginationV1.Operator_EQ, "name", "alice", nil, true},
		{paginationV1.Operator_NEQ, "name", "alice", nil, true},
		{paginationV1.Operator_GT, "age", "18", nil, true},
		{paginationV1.Operator_GTE, "age", "18", nil, true},
		{paginationV1.Operator_LT, "age", "60", nil, true},
		{paginationV1.Operator_LTE, "age", "60", nil, true},
		{paginationV1.Operator_IN, "id", `[1,2]`, nil, true},
		{paginationV1.Operator_IN, "id", "", []string{"1", "2"}, true},
		{paginationV1.Operator_NIN, "id", `[1,2]`, nil, true},
		{paginationV1.Operator_NIN, "id", "", []string{"1", "2"}, true},
		{paginationV1.Operator_BETWEEN, "age", `[18,30]`, nil, true},
		{paginationV1.Operator_BETWEEN, "age", "", []string{"18", "30"}, true},
		{paginationV1.Operator_IS_NULL, "deleted_at", "", nil, true},
		{paginationV1.Operator_IS_NOT_NULL, "deleted_at", "", nil, true},
		{paginationV1.Operator_CONTAINS, "name", "al", nil, true},
		{paginationV1.Operator_ICONTAINS, "name", "AL", nil, true},
		{paginationV1.Operator_STARTS_WITH, "name", "al", nil, true},
		{paginationV1.Operator_ISTARTS_WITH, "name", "AL", nil, true},
		{paginationV1.Operator_ENDS_WITH, "name", "ce", nil, true},
		{paginationV1.Operator_IENDS_WITH, "name", "CE", nil, true},
		{paginationV1.Operator_EXACT, "name", "alice", nil, true},
		{paginationV1.Operator_IEXACT, "name", "ALICE", nil, true},
		{paginationV1.Operator_REGEXP, "code", "^A", nil, true},
		{paginationV1.Operator_IREGEXP, "code", "^a", nil, true},
		{paginationV1.Operator_SEARCH, "bio", "go", nil, true},
		{paginationV1.Operator_EQ, "name", "   ", nil, false},
		{paginationV1.Operator_EQ, "bad;field", "x", nil, false},
	}
	for _, tc := range cases {
		_, _, ok := p.BuildExpression(db, tc.op, tc.field, tc.value, tc.values)
		if ok != tc.wantOK {
			t.Fatalf("BuildExpression(op=%v, field=%q, val=%q) ok=%v, want %v", tc.op, tc.field, tc.value, ok, tc.wantOK)
		}
	}

	// Jsonb & JsonbFieldExpr
	if expr, _ := p.JsonbFieldExpr(db, "key", "meta"); expr != "meta ->> 'key'" {
		t.Fatalf("JsonbFieldExpr = %q", expr)
	}
	if p.JsonbField(db, "bad'key", "meta") != "" {
		t.Fatal("expected empty JsonbField for invalid key")
	}
	if p.JsonbField(db, "key", "123bad") != "" {
		t.Fatal("expected empty JsonbField for invalid column")
	}
	_ = p.Jsonb(db.Session(&gorm.Session{DryRun: true}), "key", "meta")
}
