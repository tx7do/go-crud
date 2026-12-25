package mongodb

import (
	"context"
	"testing"

	"github.com/tx7do/go-utils/mapper"
)

func TestRepository_NilRequestAndClientGuards(t *testing.T) {
	type dto struct{ ID int64 }
	type ent struct{ ID int64 }

	m := mapper.NewCopierMapper[dto, ent]()
	repo := NewRepository[dto, ent](nil, "items", m, nil)

	// 回归测试：ListWithPaging / ListWithPagination 传入 nil req 不应 panic
	if _, _, err := repo.ListWithPaging(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PagingRequest")
	}
	if _, _, err := repo.ListWithPagination(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PaginationRequest")
	}
	if _, err := repo.Create(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil client/dto on Create")
	}
	if _, err := repo.BatchCreate(context.Background(), []*dto{nil}); err == nil {
		t.Fatal("expected error for nil client on BatchCreate")
	}
	if _, err := repo.Get(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error for nil client on Get")
	}
	if _, err := repo.Update(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error for nil client on Update")
	}
	if _, err := repo.Delete(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil client on Delete")
	}
	if _, err := repo.Count(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil client on Count")
	}
	if _, err := repo.Exists(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil client on Exists")
	}
}
