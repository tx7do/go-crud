package entgo

import (
	"testing"

	"github.com/tx7do/go-utils/trans"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/viewer"
)

func TestGenerateListCacheKey_IncludesQueryFilterAndNoPaging(t *testing.T) {
	type dummyDTO struct{}
	type dummyEnt struct{}

	repo := &Repository[any, any, any, any, any, any, any, any, dummyDTO, dummyEnt]{
		cacheKeyPrefix: "user:",
	}
	vc := viewer.NewUserContext(1, 10, 2, "trace", nil)

	kQuery1, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Query{Query: `{"status":"active"}`},
	})
	if err != nil {
		t.Fatalf("kQuery1 err: %v", err)
	}
	kQuery2, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Query{Query: `{"status":"banned"}`},
	})
	if err != nil {
		t.Fatalf("kQuery2 err: %v", err)
	}
	if kQuery1 == kQuery2 {
		t.Fatalf("different Query strings collided on cache key %q", kQuery1)
	}

	kFilter1, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Filter{Filter: `status = "active"`},
	})
	if err != nil {
		t.Fatalf("kFilter1 err: %v", err)
	}
	kFilter2, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Filter{Filter: `status = "banned"`},
	})
	if err != nil {
		t.Fatalf("kFilter2 err: %v", err)
	}
	if kFilter1 == kFilter2 {
		t.Fatalf("different Filter strings collided on cache key %q", kFilter1)
	}

	kNoPagingTrue, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{NoPaging: trans.Ptr(true)})
	if err != nil {
		t.Fatalf("kNoPagingTrue err: %v", err)
	}
	kNoPagingFalse, err := repo.generateListCacheKey(vc, &paginationV1.PagingRequest{NoPaging: trans.Ptr(false)})
	if err != nil {
		t.Fatalf("kNoPagingFalse err: %v", err)
	}
	if kNoPagingTrue == kNoPagingFalse {
		t.Fatalf("no_paging true/false collided on cache key %q", kNoPagingTrue)
	}

	// PaginationRequest variant
	pKey1, err := repo.generateListCacheKeyFromPagination(vc, &paginationV1.PaginationRequest{
		FilteringType: &paginationV1.PaginationRequest_Query{Query: `{"a":1}`},
	})
	if err != nil {
		t.Fatalf("pKey1 err: %v", err)
	}
	pKey2, err := repo.generateListCacheKeyFromPagination(vc, &paginationV1.PaginationRequest{
		FilteringType: &paginationV1.PaginationRequest_Query{Query: `{"a":2}`},
	})
	if err != nil {
		t.Fatalf("pKey2 err: %v", err)
	}
	if pKey1 == pKey2 {
		t.Fatalf("different PaginationRequest Query strings collided on cache key %q", pKey1)
	}
}
