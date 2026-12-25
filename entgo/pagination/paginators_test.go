package pagination

import (
	"strings"
	"sync"
	"testing"

	"entgo.io/ent/dialect/sql"

	"github.com/tx7do/go-crud/pagination"
)

func TestPaginators_BuildSelectorAndIsolation(t *testing.T) {
	origSecret := pagination.TokenSecret()
	pagination.SetTokenSecret(nil)
	defer func() { pagination.SetTokenSecret(origSecret) }()

	// 回归测试：先构造两个不同窗口的闭包再延迟执行，后者不能覆盖前者
	op := NewOffsetPaginator()
	fn1 := op.BuildSelector(10, 5)
	fn2 := op.BuildSelector(40, 20)

	s1 := sql.Select("*").From(sql.Table("users"))
	fn1(s1)
	q1, _ := s1.Query()
	if !strings.Contains(q1, "LIMIT 5 OFFSET 10") {
		t.Fatalf("fn1 was overwritten by fn2: %s", q1)
	}
	s2 := sql.Select("*").From(sql.Table("users"))
	fn2(s2)
	q2, _ := s2.Query()
	if !strings.Contains(q2, "LIMIT 20 OFFSET 40") {
		t.Fatalf("unexpected fn2 query: %s", q2)
	}

	pp := NewPagePaginator()
	pfn := pp.BuildSelector(2, 10)
	sp := sql.Select("*").From(sql.Table("users"))
	pfn(sp)
	qp, _ := sp.Query()
	if !strings.Contains(qp, "LIMIT 10 OFFSET 10") {
		t.Fatalf("unexpected page query: %s", qp)
	}

	tp := NewTokenPaginator()
	tok := pagination.EncodeAndSign(123, nil)
	tfn := tp.BuildSelector(tok, 15)
	st := sql.Select("*").From(sql.Table("users"))
	tfn(st)
	qt, args := st.Query()
	if !strings.Contains(qt, "LIMIT 15") || len(args) != 1 || args[0] != int64(123) {
		t.Fatalf("unexpected token query: %s args=%v", qt, args)
	}

	// 空 token 与非法 token 仅施加 LIMIT
	stEmpty := sql.Select("*").From(sql.Table("users"))
	tp.BuildSelector("", 7)(stEmpty)
	if q, _ := stEmpty.Query(); !strings.Contains(q, "LIMIT 7") {
		t.Fatalf("unexpected empty token query: %s", q)
	}
	stBad := sql.Select("*").From(sql.Table("users"))
	tp.BuildSelector("not-valid", 9)(stBad)
	if q, _ := stBad.Query(); !strings.Contains(q, "LIMIT 9") {
		t.Fatalf("unexpected invalid token query: %s", q)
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
			s := sql.Select("*").From(sql.Table("t"))
			op.BuildSelector(idx*5, 10)(s)
			pp.BuildSelector(idx+1, 10)(s)
			tp.BuildSelector("", 10)(s)
		}(i)
	}
	wg.Wait()
}
