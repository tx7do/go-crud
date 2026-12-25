package pagination

import (
	"sync"
	"testing"

	"github.com/tx7do/go-crud/pagination"
)

func TestPaginators_NilDBAndClosureIsolation(t *testing.T) {
	origSecret := pagination.TokenSecret()
	pagination.SetTokenSecret(nil)
	defer func() { pagination.SetTokenSecret(origSecret) }()

	op := NewOffsetPaginator()
	if got := op.BuildDB(10, 5)(nil); got != nil {
		t.Fatal("expected nil db passthrough")
	}

	pp := NewPagePaginator()
	if got := pp.BuildDB(2, 10)(nil); got != nil {
		t.Fatal("expected nil db passthrough")
	}

	tp := NewTokenPaginator()
	if got := tp.BuildDB("", 10)(nil); got != nil {
		t.Fatal("expected nil db passthrough")
	}

	// 并发调用不应触发 data race
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = op.BuildDB(idx*5, 10)
			_ = pp.BuildDB(idx+1, 10)
			_ = tp.BuildDB(pagination.EncodeAndSign(int64(idx), nil), 10)
		}(i)
	}
	wg.Wait()
}
