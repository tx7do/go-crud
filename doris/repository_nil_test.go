package doris

import (
	"context"
	"testing"

	"github.com/tx7do/go-utils/mapper"
)

func TestRepository_NilRequestAndClientGuards(t *testing.T) {
	type dto struct{ ID int64 }
	type ent struct{ ID int64 }

	m := mapper.NewCopierMapper[dto, ent]()
	repo := NewRepository[dto, ent](nil, m, "events", nil)

	if _, err := repo.ListWithPaging(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PagingRequest")
	}
	if _, err := repo.ListWithPagination(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PaginationRequest")
	}
	if _, err := repo.Count(context.Background(), "id = ?", 1); err == nil {
		t.Fatal("expected error for nil client on Count")
	}
}
