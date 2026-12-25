package paginator

import (
	"testing"

	"github.com/tx7do/go-crud/pagination"
)

func TestOffsetPaginator(t *testing.T) {
	origMax := MaxLimit
	MaxLimit = 100
	defer func() { MaxLimit = origMax }()

	p := NewOffsetPaginator(-5, 0)
	if p.Mode() != pagination.ModeOffset {
		t.Fatalf("Mode() = %v, want ModeOffset", p.Mode())
	}
	if p.Offset() != DefaultOffset || p.Limit() != DefaultLimit {
		t.Fatalf("defaults mismatch: offset=%d limit=%d", p.Offset(), p.Limit())
	}
	if p.Size() != DefaultLimit || p.Page() != 1 {
		t.Fatalf("Size/Page mismatch: size=%d page=%d", p.Size(), p.Page())
	}

	// clamp to MaxLimit
	p = NewOffsetPaginator(20, 500)
	if p.Limit() != 100 || p.Offset() != 20 {
		t.Fatalf("clamp mismatch: offset=%d limit=%d", p.Offset(), p.Limit())
	}

	// Total / TotalPages / HasNext / HasPrev
	p.SetTotal(-10)
	if p.Total() != 0 || p.TotalPages() != 1 || p.HasNext() || !p.HasPrev() {
		t.Fatalf("unexpected total=0 state: total=%d pages=%d next=%v prev=%v", p.Total(), p.TotalPages(), p.HasNext(), p.HasPrev())
	}
	p.SetTotal(250)
	if p.Total() != 250 || p.TotalPages() != 3 || !p.HasNext() {
		t.Fatalf("unexpected total=250 state: total=%d pages=%d next=%v", p.Total(), p.TotalPages(), p.HasNext())
	}

	// Token methods are no-ops
	p.SetToken("t")
	p.SetNextToken("n")
	p.SetPrevToken("p")
	p.WithToken("x")
	if p.Token() != "" || p.NextToken() != "" || p.PrevToken() != "" {
		t.Fatal("offset paginator token methods should return empty strings")
	}

	// Fluent setters
	p.WithPage(0).WithSize(0)
	if p.Offset() != 0 || p.Limit() != 1 || p.HasPrev() {
		t.Fatalf("fluent clamp mismatch: offset=%d limit=%d", p.Offset(), p.Limit())
	}
	p.WithLimit(10).WithPage(3)
	if p.Offset() != 20 || p.Limit() != 10 || p.Page() != 3 {
		t.Fatalf("WithLimit(10)/WithPage(3) mismatch: offset=%d limit=%d page=%d", p.Offset(), p.Limit(), p.Page())
	}
	p.WithOffset(-3)
	if p.Offset() != 0 {
		t.Fatalf("WithOffset(-3) = %d, want 0", p.Offset())
	}

	// Default constructor
	def := NewOffsetPaginatorWithDefault()
	if def.Offset() != DefaultOffset || def.Limit() != DefaultLimit {
		t.Fatalf("default constructor mismatch: offset=%d limit=%d", def.Offset(), def.Limit())
	}
}

func TestPagePaginator(t *testing.T) {
	origMax := MaxLimit
	MaxLimit = 100
	defer func() { MaxLimit = origMax }()

	p := NewPagePaginator(0, -1)
	if p.Mode() != pagination.ModePage {
		t.Fatalf("Mode() = %v, want ModePage", p.Mode())
	}
	if p.Page() != DefaultPage || p.Size() != DefaultPageSize {
		t.Fatalf("defaults mismatch: page=%d size=%d", p.Page(), p.Size())
	}
	if p.Offset() != 0 || p.Limit() != DefaultPageSize {
		t.Fatalf("offset/limit mismatch: offset=%d limit=%d", p.Offset(), p.Limit())
	}

	p = NewPagePaginator(2, 200)
	if p.Page() != 2 || p.Size() != 100 || p.Offset() != 100 {
		t.Fatalf("clamp mismatch: page=%d size=%d offset=%d", p.Page(), p.Size(), p.Offset())
	}

	p.SetTotal(-5)
	if p.Total() != 0 || p.TotalPages() != 1 || p.HasNext() || !p.HasPrev() {
		t.Fatalf("unexpected total=0 state: total=%d pages=%d next=%v prev=%v", p.Total(), p.TotalPages(), p.HasNext(), p.HasPrev())
	}
	p.SetTotal(250)
	if p.TotalPages() != 3 || !p.HasNext() || !p.HasPrev() {
		t.Fatalf("unexpected total=250 state: pages=%d next=%v prev=%v", p.TotalPages(), p.HasNext(), p.HasPrev())
	}

	// Token methods are no-ops
	p.SetToken("t")
	p.SetNextToken("n")
	p.SetPrevToken("p")
	p.WithToken("x")
	if p.Token() != "" || p.NextToken() != "" || p.PrevToken() != "" {
		t.Fatal("page paginator token methods should return empty strings")
	}

	p.WithPage(-2).WithSize(0)
	if p.Page() != 1 || p.Size() != 1 {
		t.Fatalf("fluent clamp mismatch: page=%d size=%d", p.Page(), p.Size())
	}
	p.WithLimit(10).WithOffset(25)
	if p.Page() != 3 || p.Size() != 10 {
		t.Fatalf("WithOffset(25) with size 10 = page %d size %d, want page 3", p.Page(), p.Size())
	}
	p.WithOffset(-1)
	if p.Page() != 1 {
		t.Fatalf("WithOffset(-1) = page %d, want 1", p.Page())
	}

	def := NewPagePaginatorWithDefault()
	if def.Page() != DefaultPage || def.Size() != DefaultPageSize {
		t.Fatalf("default constructor mismatch: page=%d size=%d", def.Page(), def.Size())
	}
}

func TestTokenPaginator(t *testing.T) {
	origMax := MaxLimit
	MaxLimit = 100
	defer func() { MaxLimit = origMax }()

	p := NewTokenPaginator("tok1", 0)
	if p.Mode() != pagination.ModeToken {
		t.Fatalf("Mode() = %v, want ModeToken", p.Mode())
	}
	if p.Token() != "tok1" || p.Limit() != DefaultLimit || p.Page() != 1 || p.Offset() != 0 {
		t.Fatalf("unexpected init state: tok=%q lim=%d page=%d off=%d", p.Token(), p.Limit(), p.Page(), p.Offset())
	}

	p.SetToken("tok2")
	p.SetNextToken("next")
	p.SetPrevToken("prev")
	if p.Token() != "tok2" || p.NextToken() != "next" || p.PrevToken() != "prev" || !p.HasNext() || !p.HasPrev() {
		t.Fatal("token getters/HasNext/HasPrev mismatch")
	}

	p.SetTotal(-1)
	if p.Total() != 0 || p.TotalPages() != 0 {
		t.Fatalf("total=0 should give TotalPages()=0, got total=%d pages=%d", p.Total(), p.TotalPages())
	}
	p.SetTotal(25)
	if p.Total() != 25 || p.TotalPages() != 3 {
		t.Fatalf("total=25 limit=10 should give TotalPages()=3, got %d", p.TotalPages())
	}

	p.WithPage(99).WithOffset(99).WithLimit(500).WithToken("tok3")
	if p.Page() != 1 || p.Offset() != 0 || p.Limit() != 100 || p.Token() != "tok3" {
		t.Fatalf("fluent mismatch: page=%d off=%d lim=%d tok=%q", p.Page(), p.Offset(), p.Limit(), p.Token())
	}
	p.WithSize(0)
	if p.Size() != 1 {
		t.Fatalf("WithSize(0) = %d, want 1", p.Size())
	}

	def := NewTokenPaginatorWithDefault()
	if def.Limit() != DefaultLimit || def.Token() != "" {
		t.Fatalf("default constructor mismatch: tok=%q lim=%d", def.Token(), def.Limit())
	}
}
