package field

import (
	"testing"

	"github.com/tx7do/go-crud/opensearch/query"
)

func TestSelector_BuildSelector(t *testing.T) {
	s := NewFieldSelector()

	// nil builder
	if got, err := s.BuildSelector(nil, []string{"a"}); err != nil || got != nil {
		t.Fatalf("nil builder: got=(%v,%v), want=(nil,nil)", got, err)
	}

	// empty fields
	qb := query.NewQueryBuilder()
	if _, err := s.BuildSelector(qb, nil); err != nil {
		t.Fatalf("empty fields err: %v", err)
	}

	// camelCase + dotted path + invalid skipped
	qbCols := query.NewQueryBuilder()
	if _, err := s.BuildSelector(qbCols, []string{"userName", "metaData.key", "bad;drop", "   "}); err != nil {
		t.Fatalf("cols err: %v", err)
	}

	// all invalid
	qbNone := query.NewQueryBuilder()
	if _, err := s.BuildSelector(qbNone, []string{"bad;field", "space here"}); err != nil {
		t.Fatalf("all invalid err: %v", err)
	}
}
