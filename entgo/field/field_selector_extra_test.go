package field

import (
	"strings"
	"testing"

	"entgo.io/ent/dialect/sql"
)

func TestSelector_BuildMethods(t *testing.T) {
	fs := NewFieldSelector()

	// nil for empty fields
	if fn, err := fs.BuildSelector(nil); err != nil || fn != nil {
		t.Fatalf("empty BuildSelector: fnIsNil=%v err=%v, want nil,nil", fn == nil, err)
	}
	if fn, err := fs.BuildSelectorWithTable("t", nil); err != nil || fn != nil {
		t.Fatalf("empty BuildSelectorWithTable: fnIsNil=%v err=%v, want nil,nil", fn == nil, err)
	}

	// BuildSelector on unregistered table (fail-open for table, still rejects invalid path)
	fn, err := fs.BuildSelector([]string{"userName", "bad;drop", "meta.key"})
	if err != nil || fn == nil {
		t.Fatalf("BuildSelector err=%v fnIsNil=%v", err, fn == nil)
	}
	s := sql.Select().From(sql.Table("custom_unregistered"))
	fn(s)
	q, _ := s.Query()
	if strings.Contains(q, "bad") {
		t.Fatalf("invalid field path should be dropped: %s", q)
	}
	if !strings.Contains(q, "user_name") || !strings.Contains(q, "meta_key") {
		t.Fatalf("expected normalized columns in %s", q)
	}

	// BuildSelectorWithTable prepends quoted table name
	fnT, err := fs.BuildSelectorWithTable("orders", []string{"id", "orders.total"})
	if err != nil || fnT == nil {
		t.Fatalf("BuildSelectorWithTable err=%v fnIsNil=%v", err, fnT == nil)
	}
	sT := sql.Select().From(sql.Table("orders"))
	fnT(sT)
	qT, _ := sT.Query()
	if !strings.Contains(qT, "orders") || !strings.Contains(qT, "id") {
		t.Fatalf("unexpected BuildSelectorWithTable query: %s", qT)
	}

	// all invalid fields -> selector unchanged
	sEmpty := sql.Select().From(sql.Table("custom_unregistered"))
	fs.BuildSelect(sEmpty, []string{"bad;field", "a..b"})
	fs.BuildSelectWithTable(sEmpty, "custom_unregistered", nil)
	fs.BuildSelectWithTable(sEmpty, "custom_unregistered", []string{"bad;field"})
}
