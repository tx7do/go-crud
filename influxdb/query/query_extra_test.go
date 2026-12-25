package query

import (
	"strings"
	"testing"
)

type rawStringer string

func (r rawStringer) String() string { return string(r) }

func TestBuilder_ExtendedCoverage(t *testing.T) {
	// Where dispatch
	qb := NewQueryBuilder("cpu").
		Select([]string{"host", "usage"}).
		Where("WHERE region = 'us'").
		Where([]string{"env = 'prod'"}).
		Where(map[string]any{"dc": "east"}).
		Where(12345). // ignored type
		GroupBy("host").
		OrderBy("", false). // ignored empty field
		OrderBy("time", true).
		OrderBy("host", false).
		Limit(20).
		Offset(5)

	withPaging := qb.Build()
	for _, want := range []string{"SELECT host, usage FROM cpu", "region = 'us'", "env = 'prod'", "dc = 'east'", "GROUP BY host", "ORDER BY time DESC, host ASC", "LIMIT 20", "OFFSET 5"} {
		if !strings.Contains(withPaging, want) {
			t.Fatalf("expected %q in %q", want, withPaging)
		}
	}

	withoutPaging := qb.BuildWithoutPaging()
	if strings.Contains(withoutPaging, "LIMIT") || strings.Contains(withoutPaging, "OFFSET") {
		t.Fatalf("BuildWithoutPaging should omit LIMIT/OFFSET, got %q", withoutPaging)
	}

	countSQL := qb.BuildCount()
	if countSQL != "SELECT COUNT(*) FROM cpu WHERE region = 'us' AND env = 'prod' AND dc = 'east'" {
		t.Fatalf("unexpected BuildCount SQL: %q", countSQL)
	}

	// WhereFromMaps operators
	qbOps := NewQueryBuilder("m").WhereFromMaps(
		map[string]any{
			"a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": []string{"x", "y"}, "h": "^web", "i": "fallback",
		},
		map[string]string{
			"a": "eq", "b": "ne", "c": "gt", "d": "gte", "e": "lt", "f": "lte", "g": "in", "h": "regex", "i": "unknown",
		},
	)
	qOps := qbOps.Build()
	for _, want := range []string{"a = 1", "b != 2", "c > 3", "d >= 4", "e < 5", "f <= 6", "g IN", "h =~", "i = 'fallback'"} {
		if !strings.Contains(qOps, want) {
			t.Fatalf("expected %q in %q", want, qOps)
		}
	}

	// WhereFromAny: nil, map, string, struct, *struct, nil pointer, fallback
	type sample struct {
		Host   string `json:"host"`
		Region string `json:",omitempty"`
		Plain  int
		hidden int
	}
	_ = sample{hidden: 1}
	var nilSample *sample
	qbAny := NewQueryBuilder("m").
		WhereFromAny(nil, nil).
		WhereFromAny(map[string]any{"k": "v"}, nil).
		WhereFromAny("x = 1", nil).
		WhereFromAny(sample{Host: "h1", Region: "r1", Plain: 2}, nil).
		WhereFromAny(&sample{Host: "h2"}, nil).
		WhereFromAny(nilSample, nil).
		WhereFromAny(99, nil)
	if !strings.Contains(qbAny.Build(), "host = 'h1'") || !strings.Contains(qbAny.Build(), "k = 'v'") {
		t.Fatalf("unexpected WhereFromAny query: %q", qbAny.Build())
	}

	// WhereFromAnys
	qbAnys := NewQueryBuilder("m").WhereFromAnys(
		nil,
		"a = 1",
		[]string{"b = 2", "", "   "},
		[]any{"c = 3"},
		map[string]any{"d": 4},
		rawStringer("e = 5"),
		42,
	)
	qAnys := qbAnys.Build()
	for _, want := range []string{"a = 1", "b = 2", "c = 3", "d = 4", "e = 5", "42"} {
		if !strings.Contains(qAnys, want) {
			t.Fatalf("expected %q in %q", want, qAnys)
		}
	}

	// BuildQueryWithParams
	built := BuildQueryWithParams("cpu", map[string]any{"host": "a"}, nil, []string{"usage"})
	if !strings.Contains(built, "SELECT usage FROM cpu WHERE host = 'a'") {
		t.Fatalf("unexpected BuildQueryWithParams: %q", built)
	}
}
