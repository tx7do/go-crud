package field

import (
	"strings"
	"testing"

	"github.com/tx7do/go-crud/influxdb/query"
)

func TestSelector_BuildSelector(t *testing.T) {
	s := NewFieldSelector()

	// nil builder
	if got, err := s.BuildSelector(nil, []string{"a"}); err != nil || got != nil {
		t.Fatalf("nil builder: got=(%v,%v), want=(nil,nil)", got, err)
	}

	// empty fields
	qb := query.NewQueryBuilder("m")
	if _, err := s.BuildSelector(qb, nil); err != nil {
		t.Fatalf("empty fields err: %v", err)
	}

	// wildcard "*"
	qbWild := query.NewQueryBuilder("m")
	if _, err := s.BuildSelector(qbWild, []string{"*"}); err != nil {
		t.Fatalf("wildcard err: %v", err)
	}
	if !strings.HasPrefix(qbWild.Build(), "SELECT * FROM m") {
		t.Fatalf("unexpected wildcard query: %s", qbWild.Build())
	}

	// camelCase + dotted path + invalid field skipped
	qbCols := query.NewQueryBuilder("m")
	if _, err := s.BuildSelector(qbCols, []string{"userName", "metaData.key", "bad;drop", "   "}); err != nil {
		t.Fatalf("cols err: %v", err)
	}
	q := qbCols.Build()
	if !strings.Contains(q, "user_name") || !strings.Contains(q, "meta_data.key") || strings.Contains(q, "bad") {
		t.Fatalf("unexpected cols query: %s", q)
	}

	// all invalid fields -> leave builder unchanged
	qbNone := query.NewQueryBuilder("m")
	if _, err := s.BuildSelector(qbNone, []string{"bad;field", "another space"}); err != nil {
		t.Fatalf("all invalid err: %v", err)
	}
}
