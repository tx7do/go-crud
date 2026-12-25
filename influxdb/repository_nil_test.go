package influxdb

import (
	"context"
	"testing"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestRepository_NilAndEmptyGuards(t *testing.T) {
	type dto struct{ Host string }
	type ent struct{ Host string }

	repo := NewRepository[dto, ent](nil, "metrics")
	ctx := context.Background()

	// 回归测试：nil req 不应 panic
	if _, _, err := repo.ListWithPaging(ctx, nil); err == nil {
		t.Fatal("expected error for nil PagingRequest")
	}
	if _, _, err := repo.ListWithPagination(ctx, nil); err == nil {
		t.Fatal("expected error for nil PaginationRequest")
	}
	if _, _, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{}); err == nil {
		t.Fatal("expected error for nil client on ListWithPaging")
	}
	if _, _, err := repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{}); err == nil {
		t.Fatal("expected error for nil client on ListWithPagination")
	}
	if _, err := repo.Create(ctx, &dto{}); err == nil {
		t.Fatal("expected error for nil client on Create")
	}
	if _, err := repo.BatchCreate(ctx, []*dto{{}}); err == nil {
		t.Fatal("expected error for nil client on BatchCreate")
	}
	if _, err := repo.Count(ctx, "host = 'a'"); err == nil {
		t.Fatal("expected error for nil client on Count")
	}
	if _, err := repo.Exists(ctx, "host = 'a'"); err == nil {
		t.Fatal("expected error for nil client on Exists")
	}

	// 空 collection 守卫
	emptyRepo := NewRepository[dto, ent](&Client{}, "")
	if _, _, err := emptyRepo.ListWithPaging(ctx, &paginationV1.PagingRequest{}); err == nil {
		t.Fatal("expected error for empty collection on ListWithPaging")
	}
	if _, _, err := emptyRepo.ListWithPagination(ctx, &paginationV1.PaginationRequest{}); err == nil {
		t.Fatal("expected error for empty collection on ListWithPagination")
	}
	if _, err := emptyRepo.Create(ctx, &dto{}); err == nil {
		t.Fatal("expected error for empty collection on Create")
	}
	if _, err := emptyRepo.BatchCreate(ctx, []*dto{{}}); err == nil {
		t.Fatal("expected error for empty collection on BatchCreate")
	}
	if _, err := emptyRepo.Count(ctx, ""); err == nil {
		t.Fatal("expected error for empty collection on Count")
	}
	if _, err := emptyRepo.Exists(ctx, ""); err == nil {
		t.Fatal("expected error for empty collection on Exists")
	}

	// 非空 collection + dto nil / empty dtos
	cRepo := NewRepository[dto, ent](&Client{}, "metrics")
	if _, err := cRepo.Create(ctx, nil); err == nil {
		t.Fatal("expected error for nil dto on Create")
	}
	if got, err := cRepo.BatchCreate(ctx, nil); err != nil || got != nil {
		t.Fatalf("empty BatchCreate: got=(%v,%v), want=(nil,nil)", got, err)
	}
}
