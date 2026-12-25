package filter

import (
	"strings"
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"
)

func TestProcessor_InsensitiveRegexPreservesClasses(t *testing.T) {
	p := NewProcessor()

	for _, d := range []string{dialect.Postgres, dialect.MySQL, dialect.SQLite} {
		s := sql.Dialect(d).Select("*").From(sql.Table("docs"))
		pred := p.InsensitiveRegex(s, sql.P(), "code", `^\D+\S+$`)
		s.Where(pred)
		_, args := s.Query()
		if len(args) != 1 {
			t.Fatalf("dialect %s: expected 1 arg, got %v", d, args)
		}
		got := args[0].(string)
		// 回归测试：不能 ToLower 破坏 \D / \S 等正则元字符
		if !strings.Contains(got, `\D`) || !strings.Contains(got, `\S`) {
			t.Fatalf("dialect %s: InsensitiveRegex corrupted regex class: %q", d, got)
		}
	}
}

func TestProcessor_DatePartPostgresUnquoted(t *testing.T) {
	p := NewProcessor()
	s := sql.Dialect(dialect.Postgres).Select("*").From(sql.Table("events"))
	pred := p.DatePart(s, sql.P(), "year", "created_at")
	s.Where(pred)
	q, _ := s.Query()
	// 回归测试：PostgreSQL EXTRACT(YEAR FROM col) 不应带单引号
	if !strings.Contains(q, "EXTRACT(YEAR FROM") || strings.Contains(q, "'YEAR'") {
		t.Fatalf("unexpected Postgres DatePart SQL: %s", q)
	}

	got := p.DatePartField(s, "month", "created_at")
	if !strings.Contains(got, "EXTRACT(MONTH FROM") || strings.Contains(got, "'MONTH'") {
		t.Fatalf("unexpected Postgres DatePartField SQL: %s", got)
	}

	// invalid datePart returns empty / no-op
	if p.DatePartField(s, "bad'part", "created_at") != "" {
		t.Fatal("expected empty string for invalid datePart")
	}
}
