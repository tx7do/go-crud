package pagination

import (
	"strings"
	"sync"
	"testing"

	"github.com/tx7do/go-crud/clickhouse/query"
)

func TestOffsetAndPagePaginator(t *testing.T) {
	op := NewOffsetPaginator()
	qb := query.NewQueryBuilder("t", nil)
	op.BuildClause(qb, 0, 10)
	sql, _ := qb.Build()
	if !strings.Contains(sql, "LIMIT 10") || strings.Contains(sql, "OFFSET") {
		t.Fatalf("unexpected sql for offset=0 limit=10: %s", sql)
	}

	qb2 := query.NewQueryBuilder("t", nil)
	op.BuildClause(qb2, 20, 10)
	sql2, _ := qb2.Build()
	if !strings.Contains(sql2, "LIMIT 10") || !strings.Contains(sql2, "OFFSET 20") {
		t.Fatalf("unexpected sql for offset=20 limit=10: %s", sql2)
	}

	pp := NewPagePaginator()
	qb3 := query.NewQueryBuilder("t", nil)
	pp.BuildClause(qb3, 1, 15)
	sql3, _ := qb3.Build()
	if !strings.Contains(sql3, "LIMIT 15") || strings.Contains(sql3, "OFFSET") {
		t.Fatalf("unexpected sql for page=1 size=15: %s", sql3)
	}

	qb4 := query.NewQueryBuilder("t", nil)
	pp.BuildClause(qb4, 3, 15)
	sql4, _ := qb4.Build()
	if !strings.Contains(sql4, "LIMIT 15") || !strings.Contains(sql4, "OFFSET 30") {
		t.Fatalf("unexpected sql for page=3 size=15: %s", sql4)
	}
}

func TestPaginators_ConcurrentNoRace(t *testing.T) {
	op := NewOffsetPaginator()
	pp := NewPagePaginator()
	tp := NewTokenPaginator()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			qb1 := query.NewQueryBuilder("t", nil)
			op.BuildClause(qb1, idx*5, 10)
			qb2 := query.NewQueryBuilder("t", nil)
			pp.BuildClause(qb2, idx+1, 12)
			qb3 := query.NewQueryBuilder("t", nil)
			tp.BuildClause(qb3, "", 8)
		}(i)
	}
	wg.Wait()
}
