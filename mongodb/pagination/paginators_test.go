package pagination

import (
	"sync"
	"testing"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"

	"github.com/tx7do/go-crud/mongodb/query"
	"github.com/tx7do/go-crud/pagination"
)

func TestTokenPaginator_PreservesExistingFiltersAndTenantID(t *testing.T) {
	origSecret := pagination.TokenSecret()
	pagination.SetTokenSecret(nil)
	defer func() { pagination.SetTokenSecret(origSecret) }()

	tok := pagination.EncodeAndSign(42, nil)
	qb := query.NewQueryBuilder()
	qb.Where(bsonV2.M{"tenant_id": int64(7), "status": "active"})

	p := NewTokenPaginator()
	p.BuildClause(qb, tok, 10)

	filterAny, _, err := qb.BuildFind()
	if err != nil {
		t.Fatalf("BuildFind error: %v", err)
	}
	filter, ok := filterAny.(bsonV2.M)
	if !ok {
		t.Fatalf("expected bsonV2.M filter, got %T", filterAny)
	}

	// 回归测试：此前 SetFilter 会抹掉 tenant_id 与 status
	if filter["tenant_id"] != int64(7) {
		t.Fatalf("tenant_id filter was wiped: %+v", filter)
	}
	if filter["status"] != "active" {
		t.Fatalf("status filter was wiped: %+v", filter)
	}
	idCond, ok := filter["id"].(bsonV2.M)
	if !ok || idCond["$gt"] != int64(42) {
		t.Fatalf("expected id.$gt == 42, got %+v", filter["id"])
	}
}

func TestPaginators_OffsetPageTokenAndConcurrency(t *testing.T) {
	op := NewOffsetPaginator()
	pp := NewPagePaginator()
	tp := NewTokenPaginator()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			qb1 := query.NewQueryBuilder()
			op.BuildClause(qb1, idx*5, 10)
			qb2 := query.NewQueryBuilder()
			pp.BuildClause(qb2, idx+1, 15)
			qb3 := query.NewQueryBuilder()
			tp.BuildClause(qb3, "", 20)
			tp.BuildClause(qb3, "invalid-token", 20)
		}(i)
	}
	wg.Wait()
}
