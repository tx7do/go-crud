package nebula

import (
	"context"
	"fmt"
	"testing"

	"github.com/tx7do/go-utils/mapper"
	nebula "github.com/vesoft-inc/nebula-go/v3"
	ng "github.com/vesoft-inc/nebula-go/v3/nebula"
	"github.com/vesoft-inc/nebula-go/v3/nebula/graph"
)

// fakeExecutor 记录型 sessionExecutor 替身（离线测试用）。
type fakeExecutor struct {
	stmts     []string
	params    []map[string]any
	responses []*nebula.ResultSet
	err       error
	callIdx   int
}

func (f *fakeExecutor) Execute(_ context.Context, stmt string, params map[string]any) (*nebula.ResultSet, error) {
	f.stmts = append(f.stmts, stmt)
	f.params = append(f.params, params)
	if f.err != nil {
		return nil, f.err
	}
	idx := f.callIdx
	f.callIdx++
	if idx < len(f.responses) {
		return f.responses[idx], nil
	}
	return emptyResultSet(), nil
}

// emptyResultSet 构造一个成功的空 ResultSet。
func emptyResultSet() *nebula.ResultSet {
	rs, err := nebula.GenResultSet(&graph.ExecutionResponse{
		ErrorCode: ng.ErrorCode_SUCCEEDED,
	})
	if err != nil {
		panic(err)
	}
	return rs
}

// makeVertexResultSet 构造包含 (props, vid) 行的 ResultSet。
func makeVertexResultSet(rows []struct {
	vid   string
	props map[string]any
}) *nebula.ResultSet {
	ngRows := make([]*ng.Row, 0, len(rows))
	for _, r := range rows {
		kv := make(map[string]*ng.Value, len(r.props))
		for k, v := range r.props {
			kv[k] = toNebulaValue(v)
		}
		ngRows = append(ngRows, &ng.Row{
			Values: []*ng.Value{
				{MVal: &ng.NMap{Kvs: kv}},
				{SVal: []byte(r.vid)},
			},
		})
	}
	rs, err := nebula.GenResultSet(&graph.ExecutionResponse{
		ErrorCode: ng.ErrorCode_SUCCEEDED,
		Data: &ng.DataSet{
			ColumnNames: [][]byte{[]byte("props"), []byte("vid")},
			Rows:        ngRows,
		},
	})
	if err != nil {
		panic(err)
	}
	return rs
}

// makeCountResultSet 构造包含单个 cnt 列的 ResultSet。
func makeCountResultSet(cnt int64) *nebula.ResultSet {
	rs, err := nebula.GenResultSet(&graph.ExecutionResponse{
		ErrorCode: ng.ErrorCode_SUCCEEDED,
		Data: &ng.DataSet{
			ColumnNames: [][]byte{[]byte("cnt")},
			Rows: []*ng.Row{
				{Values: []*ng.Value{{IVal: &cnt}}},
			},
		},
	})
	if err != nil {
		panic(err)
	}
	return rs
}

// toNebulaValue 把 Go 标量转换为 nebula thrift Value。
func toNebulaValue(v any) *ng.Value {
	switch t := v.(type) {
	case nil:
		nt := ng.NullType___NULL__
		return &ng.Value{NVal: &nt}
	case string:
		return &ng.Value{SVal: []byte(t)}
	case bool:
		return &ng.Value{BVal: &t}
	case int:
		iv := int64(t)
		return &ng.Value{IVal: &iv}
	case int64:
		return &ng.Value{IVal: &t}
	case float64:
		return &ng.Value{FVal: &t}
	default:
		panic(fmt.Sprintf("unsupported fake value type %T", v))
	}
}

// newFakeRepo 构造绑定 fakeExecutor 的仓库与客户端。
func newFakeRepo[DTO any, ENTITY any](t *testing.T, tag string, fe *fakeExecutor) *Repository[DTO, ENTITY] {
	t.Helper()
	cli, err := NewClient(WithSessionExecutor(fe))
	if err != nil {
		t.Fatalf("NewClient with fake executor failed: %v", err)
	}
	return NewRepository[DTO, ENTITY](cli, tag, mapper.NewCopierMapper[DTO, ENTITY](), nil)
}
