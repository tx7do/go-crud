package clickhouse

import (
	"context"
	"errors"
	"testing"

	"github.com/tx7do/go-utils/mapper"
)

func TestClient_QueryRowNilConn(t *testing.T) {
	c := &Client{}
	var dest struct{ ID int64 }
	// 回归测试：conn 为 nil 时不应 panic
	if err := c.QueryRow(context.Background(), &dest, "SELECT 1"); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("QueryRow(nil conn) err = %v, want ErrClientNotInitialized", err)
	}
}

func TestRepository_NilRequestGuards(t *testing.T) {
	type dto struct{ ID int64 }
	type ent struct{ ID int64 }

	m := mapper.NewCopierMapper[dto, ent]()
	repo := NewRepository[dto, ent](nil, m, "events", nil)

	// 回归测试：ListWithPaging / ListWithPagination 传入 nil req 不应 panic
	if _, err := repo.ListWithPaging(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PagingRequest")
	}
	if _, err := repo.ListWithPagination(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil PaginationRequest")
	}
}

func TestExpandINPlaceholders(t *testing.T) {
	if got := expandINPlaceholders("id IN (?)", 3); got != "id IN (?,?,?)" {
		t.Fatalf("n=3: got %q, want %q", got, "id IN (?,?,?)")
	}
	if got := expandINPlaceholders("id IN (?)", 0); got != "id IN (NULL)" {
		t.Fatalf("n=0: got %q, want %q", got, "id IN (NULL)")
	}
	if got := expandINPlaceholders("id IN (?)", 1); got != "id IN (?)" {
		t.Fatalf("n=1: got %q, want %q", got, "id IN (?)")
	}
}
