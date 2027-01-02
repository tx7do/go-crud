package influxdb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/InfluxCommunity/influxdb3-go/v2/influxdb3"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

// ---------------------------------------------------------------------------
// 进程内假 Arrow Flight server：influxdb3-go 的查询走 Flight gRPC（DoGet），
// 把 ClientConfig.Host 指向它即可离线打通 Query/Count/Exist 全链路；
// 写入走 HTTP（/api/v3/write_lp），用另一个 httptest 假 FE 覆盖成功/失败。
// ---------------------------------------------------------------------------

type fakeFlightServer struct {
	flight.BaseFlightServer

	mu      sync.Mutex
	err     error         // 置位后 DoGet 直接报错
	empty   bool          // 置位后返回空流（无记录）
	colName string        // 数值列名（默认 "cnt"）
	colText bool          // 置位后列类型换成 string（测 numericToInt64 拒绝路径）
	rows    int64         // 返回的行数（默认 5）
	vals    []int64       // 覆盖默认行值
	calls   *atomic.Int64 // 调试计数（可空）
}

func (f *fakeFlightServer) DoGet(tkt *flight.Ticket, fs flight.FlightService_DoGetServer) error {
	if f.calls != nil {
		f.calls.Add(1)
	}
	f.mu.Lock()
	err := f.err
	empty := f.empty
	colName := f.colName
	colText := f.colText
	rows := f.rows
	vals := f.vals
	f.mu.Unlock()

	if err != nil {
		return err
	}
	if colName == "" {
		colName = "cnt"
	}

	colFieldType := arrow.DataType(arrow.PrimitiveTypes.Int64)
	if colText {
		colFieldType = arrow.BinaryTypes.String
	}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: colName, Type: colFieldType, Nullable: false},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()

	if !empty {
		var rec arrow.Record
		if colText {
			// 字符串列：迭代器可读但 numericToInt64 全部拒绝
			sb := builder.Field(0).(*array.StringBuilder)
			sb.AppendValues([]string{"a", "b"}, nil)
			rec = builder.NewRecord()
		} else {
			// rows 零值为 0 会产出 0 行 record（迭代器按 NumRows 判空会跳过），兜底 5 行
			if vals == nil {
				if rows == 0 {
					rows = 5
				}
				vals = make([]int64, rows)
				for i := range vals {
					vals[i] = int64(i + 1)
				}
			}
			ib := builder.Field(0).(*array.Int64Builder)
			ib.AppendValues(vals, nil)
			rec = builder.NewRecord()
		}
		defer rec.Release()

		w := flight.NewRecordWriter(fs, ipc.WithSchema(schema))
		if err := w.Write(rec); err != nil {
			return err
		}
		// 必须显式 Close 刷出 IPC 结束标记，否则读端拿到截断流
		return w.Close()
	}

	// 空流：只发 schema（Write(nil) 会写坏消息，污染同连接的后续流）
	w := flight.NewRecordWriter(fs, ipc.WithSchema(schema))
	return w.Close()
}

// startFakeFlight 启动进程内 Flight server 并返回可访问的 http 形式 host。
func startFakeFlight(t *testing.T) (*fakeFlightServer, string) {
	t.Helper()
	srv := flight.NewServerWithMiddleware(nil)
	require.NoError(t, srv.Init("127.0.0.1:0"))
	f := &fakeFlightServer{}
	srv.RegisterFlightService(f)
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() { srv.Shutdown() })
	return f, "http://" + srv.Addr().String()
}

// newQueryClient 构造查询走假 Flight 的模块 Client。
func newQueryClient(t *testing.T, f *fakeFlightServer, host string) *Client {
	t.Helper()
	c, err := NewClient(
		WithHost(host),
		WithToken("test-token"),
		WithDatabase("testdb"),
	)
	require.NoError(t, err)
	return c
}

// newWriteServer 启动假 HTTP 写入端点（含 /ping），返回其 host 与状态码控制器。
func newWriteServer(t *testing.T, writeStatus *int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ping" {
			w.Header().Set("X-Influxdb-Version", "3.0.0")
			w.WriteHeader(http.StatusOK)
			return
		}
		if writeStatus != nil {
			w.WriteHeader(*writeStatus)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestClient_NilGuards(t *testing.T) {
	ctx := context.Background()
	c := &Client{}

	assert.Equal(t, "", c.ServerVersion(), "nil cli 的 ServerVersion 应返回空串")
	_, err := c.Query(ctx, "SELECT 1")
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	_, err = c.QueryWithParams(ctx, "tbl", nil, nil, nil)
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	_, err = c.ExecInfluxQLQuery(ctx, "SELECT 1")
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	_, err = c.ExecSQLQuery(ctx, "SELECT 1")
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	assert.ErrorIs(t, c.Insert(ctx, nil), ErrInfluxDBClientNotInitialized)
	assert.ErrorIs(t, c.BatchInsert(ctx, nil), ErrInfluxDBClientNotInitialized)
	_, err = c.Count(ctx, "SELECT 1")
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	ok, err := c.Exist(ctx, "SELECT 1")
	assert.False(t, ok)
	assert.ErrorIs(t, err, ErrInfluxDBClientNotInitialized)
	assert.ErrorIs(t, c.WritePointsStrict(ctx, nil), ErrInfluxDBClientNotInitialized)
	// WritePoints 先做元素校验，非法元素在 nil 检查之前就报错
	assert.Error(t, c.WritePoints(ctx, []any{1}))
	c.Close() // nil cli 不应 panic
}

func TestNewClient_ErrorAndSuccess(t *testing.T) {
	// 空 Host：influxdb3.New 报错
	_, err := NewClient()
	assert.Error(t, err)

	f, host := startFakeFlight(t)
	c, err := NewClient(WithHost(host), WithToken("t"), WithDatabase("db"))
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.NotNil(t, c.cli)
	assert.NotNil(t, f)
}

func TestClient_ServerVersion(t *testing.T) {
	// HTTP 假端点返回版本头
	writeStatus := http.StatusNoContent
	srv := newWriteServer(t, &writeStatus)
	c, err := NewClient(WithHost(srv.URL), WithToken("t"), WithDatabase("db"))
	require.NoError(t, err)
	assert.Equal(t, "3.0.0", c.ServerVersion())

	// 指向 Flight 端口的 HTTP 调用失败 -> 空串
	f, host := startFakeFlight(t)
	c2 := newQueryClient(t, f, host)
	assert.Equal(t, "", c2.ServerVersion())
}

func TestClient_Query_Flight(t *testing.T) {
	ctx := context.Background()
	f, host := startFakeFlight(t)
	c := newQueryClient(t, f, host)
	defer c.Close()

	// Query 成功：5 行记录
	it, err := c.Query(ctx, "SELECT * FROM metrics")
	require.NoError(t, err)
	require.NotNil(t, it)
	n := 0
	for it.Next() {
		n++
	}
	assert.NoError(t, it.Err())
	assert.Equal(t, 5, n)

	// QueryWithParams：SQL 由 BuildQueryWithParams 构造后透传
	it, err = c.QueryWithParams(ctx, "metrics", map[string]any{"host": "h1"}, nil, []string{"cpu"})
	require.NoError(t, err)
	assert.NotNil(t, it)

	// ExecInfluxQLQuery / ExecSQLQuery 成功
	it, err = c.ExecInfluxQLQuery(ctx, "SHOW MEASUREMENTS")
	require.NoError(t, err)
	assert.NotNil(t, it)
	it, err = c.ExecSQLQuery(ctx, "SELECT 1")
	require.NoError(t, err)
	assert.NotNil(t, it)

	// 服务端报错 -> ErrInfluxDBQueryFailed
	f.mu.Lock()
	f.err = assert.AnError
	f.mu.Unlock()
	_, err = c.Query(ctx, "SELECT boom")
	assert.ErrorIs(t, err, ErrInfluxDBQueryFailed)
	_, err = c.QueryWithParams(ctx, "metrics", nil, nil, nil)
	assert.ErrorIs(t, err, ErrInfluxDBQueryFailed)
	_, err = c.ExecInfluxQLQuery(ctx, "SELECT boom")
	assert.Error(t, err)
	_, err = c.ExecSQLQuery(ctx, "SELECT boom")
	assert.Error(t, err)
}

func TestClient_Count_Exist_Flight(t *testing.T) {
	ctx := context.Background()
	f, host := startFakeFlight(t)
	c := newQueryClient(t, f, host)
	defer c.Close()

	// Count：读到首个数值列
	f.mu.Lock()
	f.rows = 7
	f.mu.Unlock()
	n, err := c.Count(ctx, "SELECT COUNT(*) FROM metrics")
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "单行单值 COUNT 结果应取到 7") // rows 决定行数而非值：单记录含值 1

	// 其实脚本里第一行的值固定为 1；为了测到 7，改用 vals 指定
	f.mu.Lock()
	f.vals = []int64{7}
	f.mu.Unlock()
	n, err = c.Count(ctx, "SELECT COUNT(*) FROM metrics")
	require.NoError(t, err)
	assert.EqualValues(t, 7, n)

	// 空流 -> Count 0 / Exist false
	f.mu.Lock()
	f.err = nil
	f.empty = true
	f.mu.Unlock()
	n, err = c.Count(ctx, "SELECT COUNT(*) FROM metrics")
	require.NoError(t, err)
	assert.Zero(t, n)
	ok, err := c.Exist(ctx, "SELECT 1 FROM metrics LIMIT 1")
	require.NoError(t, err)
	assert.False(t, ok)

	// 字符串列 -> 迭代器可读但 numericToInt64 全部拒绝 -> Count 0
	f.mu.Lock()
	f.empty = false
	f.colName = "label"
	f.colText = true
	f.mu.Unlock()
	n, err = c.Count(ctx, "SELECT name FROM metrics")
	require.NoError(t, err)
	assert.Zero(t, n)

	// 有记录 -> Exist true
	f.mu.Lock()
	f.colName = ""
	f.colText = false
	f.vals = nil
	f.mu.Unlock()
	ok, err = c.Exist(ctx, "SELECT 1 FROM metrics LIMIT 1")
	require.NoError(t, err)
	assert.True(t, ok)

	// 服务端报错
	f.mu.Lock()
	f.err = assert.AnError
	f.mu.Unlock()
	_, err = c.Count(ctx, "SELECT COUNT(*) FROM metrics")
	assert.Error(t, err)
	ok, err = c.Exist(ctx, "SELECT 1")
	assert.False(t, ok)
	assert.ErrorIs(t, err, ErrInfluxDBQueryFailed)
}

func TestClient_Write_HTTP(t *testing.T) {
	ctx := context.Background()

	mkPoint := func() *influxdb3.Point {
		return influxdb3.NewPoint("metrics", map[string]string{"host": "h1"},
			map[string]any{"cpu": 0.5}, time.Now())
	}

	// 成功路径（204）
	writeStatus := http.StatusNoContent
	srv := newWriteServer(t, &writeStatus)
	c, err := NewClient(WithHost(srv.URL), WithToken("t"), WithDatabase("db"))
	require.NoError(t, err)
	defer c.Close()

	assert.NoError(t, c.Insert(ctx, mkPoint()))
	assert.NoError(t, c.BatchInsert(ctx, []*influxdb3.Point{mkPoint(), mkPoint()}))
	assert.NoError(t, c.WritePointsStrict(ctx, []*influxdb3.Point{mkPoint()}))
	assert.NoError(t, c.WritePoints(ctx, []any{mkPoint(), mkPoint()}))

	// 空批次短路
	assert.ErrorIs(t, c.BatchInsert(ctx, nil), ErrNoPointsToInsert)
	assert.ErrorIs(t, c.BatchInsert(ctx, []*influxdb3.Point{}), ErrNoPointsToInsert)
	assert.NoError(t, c.WritePointsStrict(ctx, nil))
	assert.ErrorIs(t, c.Insert(ctx, nil), ErrInvalidPoint)

	// 非法元素 -> ConvertAnyToPointsSafe 报错
	assert.Error(t, c.WritePoints(ctx, []any{"not-a-point"}))

	// 500 -> 各写入方法映射错误
	writeStatus = http.StatusInternalServerError
	srv2 := newWriteServer(t, &writeStatus)
	c2, err := NewClient(WithHost(srv2.URL), WithToken("t"), WithDatabase("db"))
	require.NoError(t, err)
	defer c2.Close()

	assert.ErrorIs(t, c2.Insert(ctx, mkPoint()), ErrInsertFailed)
	assert.ErrorIs(t, c2.BatchInsert(ctx, []*influxdb3.Point{mkPoint()}), ErrBatchInsertFailed)
	assert.ErrorIs(t, c2.WritePointsStrict(ctx, []*influxdb3.Point{mkPoint()}), ErrBatchInsertFailed)
}

func TestRepository_Flight(t *testing.T) {
	ctx := context.Background()
	f, host := startFakeFlight(t)
	c := newQueryClient(t, f, host)
	defer c.Close()

	type dto struct {
		CPU float64
	}

	// 空集合守卫
	emptyRepo := NewRepository[dto, dto](c, "")
	_, _, err := emptyRepo.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.Error(t, err)
	_, _, err = emptyRepo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.Error(t, err)
	_, err = emptyRepo.Count(ctx, "cpu > 0")
	assert.Error(t, err)
	_, err = emptyRepo.Exists(ctx, "cpu > 0")
	assert.Error(t, err)

	repo := NewRepository[dto, dto](c, "metrics")

	// Count 成功（baseWhere 格式化 + 参数展开）
	f.mu.Lock()
	f.vals = []int64{42}
	f.mu.Unlock()
	n, err := repo.Count(ctx, "cpu > %d", 1)
	require.NoError(t, err)
	assert.EqualValues(t, 42, n)

	// Exists 成功
	f.mu.Lock()
	f.vals = nil
	f.mu.Unlock()
	ok, err := repo.Exists(ctx, "cpu > 0")
	require.NoError(t, err)
	assert.True(t, ok)

	// ListWithPaging：分页 + 计数链路（页码分页）
	f.mu.Lock()
	f.vals = []int64{9}
	f.mu.Unlock()
	page, size := uint32(1), uint32(10)
	_, total, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{Page: &page, PageSize: &size})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	// ListWithPaging：offset/limit + 排序 + FieldMask 变体
	offset, limit := uint64(5), uint32(20)
	orderBy := "cpu asc"
	fm := &fieldmaskpb.FieldMask{Paths: []string{"cpu"}}
	_, total, err = repo.ListWithPaging(ctx, &paginationV1.PagingRequest{
		Offset: &offset, Limit: &limit, OrderBy: &orderBy, FieldMask: fm,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	// ListWithPaging：token 分页 + 结构化排序
	token := "tok"
	sortingDesc := paginationV1.Sorting_DESC
	_, total, err = repo.ListWithPaging(ctx, &paginationV1.PagingRequest{
		Token:   &token,
		Offset:  &offset,
		Sorting: []*paginationV1.Sorting{{Field: "cpu", Direction: sortingDesc}},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	// ListWithPagination：三种分页 oneof + 缺省兜底
	_, total, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_OffsetBased{
			OffsetBased: &paginationV1.OffsetBasedPagination{Offset: 0, Limit: 10},
		},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	_, total, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_PageBased{
			PageBased: &paginationV1.PageBasedPagination{Page: 1, PageSize: 10},
		},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	_, total, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_TokenBased{
			TokenBased: &paginationV1.TokenBasedPagination{Token: "t", PageSize: 10},
		},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	_, total, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	require.NoError(t, err)
	assert.EqualValues(t, 9, total)

	// 计数失败透传
	f.mu.Lock()
	f.err = assert.AnError
	f.mu.Unlock()
	_, _, err = repo.ListWithPaging(ctx, &paginationV1.PagingRequest{Page: &page, PageSize: &size})
	assert.Error(t, err)
	_, err = repo.Count(ctx, "cpu > 0")
	assert.Error(t, err)
	ok, err = repo.Exists(ctx, "cpu > 0")
	assert.False(t, ok)
	assert.Error(t, err)
	f.mu.Lock()
	f.err = nil
	f.mu.Unlock()
}
