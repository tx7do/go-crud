package pagination

import (
	"strings"
	"sync"
	"testing"

	"github.com/tx7do/go-crud/influxdb/query"
	"github.com/tx7do/go-crud/pagination"
)

func TestTokenPaginator_DecodesTokenAndConcurrent(t *testing.T) {
	origSecret := pagination.TokenSecret()
	pagination.SetTokenSecret(nil)
	defer func() { pagination.SetTokenSecret(origSecret) }()

	tp := NewTokenPaginator()

	// 有效 token 应生成 WHERE id > <lastID> LIMIT <size>
	tok := pagination.EncodeAndSign(55, nil)
	qb := query.NewQueryBuilder("metrics")
	tp.BuildClause(qb, tok, 10)
	got := qb.Build()
	if !strings.Contains(got, "id > 55") || !strings.Contains(got, "LIMIT 10") {
		t.Fatalf("expected token cursor in query, got %q", got)
	}

	// 空 token / 非法 token 仅施加 LIMIT
	qbEmpty := query.NewQueryBuilder("metrics")
	tp.BuildClause(qbEmpty, "", 12)
	if q := qbEmpty.Build(); strings.Contains(q, "id >") || !strings.Contains(q, "LIMIT 12") {
		t.Fatalf("unexpected empty token query: %q", q)
	}
	qbBad := query.NewQueryBuilder("metrics")
	tp.BuildClause(qbBad, "invalid-token", 8)
	if q := qbBad.Build(); strings.Contains(q, "id >") || !strings.Contains(q, "LIMIT 8") {
		t.Fatalf("unexpected invalid token query: %q", q)
	}

	// nil builder 不 panic
	if tp.BuildClause(nil, tok, 10) != nil {
		t.Fatal("expected nil builder passthrough")
	}

	// 并发安全
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			b := query.NewQueryBuilder("metrics")
			tp.BuildClause(b, pagination.EncodeAndSign(int64(idx), nil), 10)
		}(i)
	}
	wg.Wait()
}
