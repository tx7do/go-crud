package filter

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/influxdb/query"
)

func TestStructuredFilter_JsonValue(t *testing.T) {
	sf := NewStructuredFilter()
	qb := query.NewQueryBuilder("metrics")
	_, err := sf.BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field:      "host",
				Op:         paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_JsonValue{JsonValue: structpb.NewStringValue("node-1")},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildSelectors err: %v", err)
	}
	q := qb.Build()
	if !strings.Contains(q, "node-1") {
		t.Fatalf("expected JsonValue 'node-1' in query, got %q", q)
	}
}
