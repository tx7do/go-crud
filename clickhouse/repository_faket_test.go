package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-utils/trans"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/clickhouse/mixin"
	"github.com/tx7do/go-crud/clickhouse/query"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
)

// ---------------------------------------------------------------------------
// repository.go CRUD 离线测试：脚本化 fakeConn 驱动成功与 DB 错误两条路径。
// 复用 client_test.go 的 Candle 结构与 tenant_enforce_test.go 的
// scopedEntity / testEnforceViewer。
// ---------------------------------------------------------------------------

// fakeUserEntity 带主键的测试实体（Update/Upsert 需要可识别的 pk）。
type fakeUserEntity struct {
	ID   int64   `ch:"id" pk:"true"`
	Name string  `ch:"name"`
	Age  *int32  `ch:"age"`
	Note *string `ch:"note"`
}

// fakeSoftDeleteEntity 带 deleted_at 字段的软删除实体（带租户 mixin）。
type fakeSoftDeleteEntity struct {
	mixin.TenantID
	ID        int64      `ch:"id"`
	DeletedAt *time.Time `ch:"deleted_at"`
}

// fakePlainSoftEntity 无租户 mixin 的软删除实体（后台上下文可直接操作）。
type fakePlainSoftEntity struct {
	ID        int64      `ch:"id"`
	DeletedAt *time.Time `ch:"deleted_at"`
}

func newFakeRepository(t *testing.T, fc *fakeConn) *Repository[Candle, Candle] {
	t.Helper()
	return NewRepository[Candle, Candle](
		newFakeClient(fc),
		mapper.NewCopierMapper[Candle, Candle](),
		"candles",
		nil,
	)
}

func fakeCandleRows(n int) *fakeRows {
	rows := newFakeRows()
	for i := 0; i < n; i++ {
		sym := "S" + string(rune('A'+i))
		rows.rows = append(rows.rows, &Candle{
			Symbol: Ptr(sym),
			Open:   Ptr(float64(i) + 0.5),
			Close:  Ptr(float64(i) + 0.9),
		})
	}
	return rows
}

// ---------------------------------------------------------------------------
// Count / countInternal
// ---------------------------------------------------------------------------

func TestFakeRepository_Count(t *testing.T) {
	ctx := context.Background()

	// client 为 nil
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.Count(ctx, "")
	assert.ErrorContains(t, err, "clickhouse client is nil")

	// table 为空
	fc0 := newFakeConn()
	emptyTableRepo := newFakeRepository(t, fc0)
	emptyTableRepo.table = ""
	_, err = emptyTableRepo.Count(ctx, "")
	assert.ErrorContains(t, err, "table is empty")

	// 成功：自动补 WHERE 前缀
	fc := newFakeConn()
	fc.enqueueRows(newFakeRows([]any{uint64(42)}))
	repo := newFakeRepository(t, fc)
	total, err := repo.Count(ctx, "symbol = ?", "AAPL")
	require.NoError(t, err)
	assert.Equal(t, int64(42), total)

	calls := fc.queryCalls()
	require.Len(t, calls, 1)
	assert.Equal(t, "SELECT COUNT(1) FROM candles WHERE symbol = ?", calls[0].sql)
	require.Len(t, calls[0].args, 1)
	assert.Equal(t, "AAPL", calls[0].args[0])

	// 成功：自带 WHERE 前缀不重复添加
	fc1 := newFakeConn()
	fc1.enqueueRows(newFakeRows([]any{uint64(7)}))
	_, err = newFakeRepository(t, fc1).Count(ctx, "WHERE symbol = 'x'")
	require.NoError(t, err)
	assert.Equal(t, "SELECT COUNT(1) FROM candles WHERE symbol = 'x'", fc1.queryCalls()[0].sql)

	// 成功：空条件
	fc2 := newFakeConn()
	fc2.enqueueRows(newFakeRows([]any{uint64(3)}))
	_, err = newFakeRepository(t, fc2).Count(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, "SELECT COUNT(1) FROM candles", fc2.queryCalls()[0].sql)

	// 单切片参数展开 + IN (?) 占位符同步展开
	fc3 := newFakeConn()
	fc3.enqueueRows(newFakeRows([]any{uint64(2)}))
	_, err = newFakeRepository(t, fc3).Count(ctx, "symbol IN (?)", []string{"A", "B", "C"})
	require.NoError(t, err)
	call := fc3.queryCalls()[0]
	assert.Contains(t, call.sql, "IN (?,?,?)")
	assert.Len(t, call.args, 3)

	// 空切片 → IN (NULL)
	fc4 := newFakeConn()
	fc4.enqueueRows(newFakeRows([]any{uint64(0)}))
	_, err = newFakeRepository(t, fc4).Count(ctx, "symbol IN (?)", []string{})
	require.NoError(t, err)
	assert.Contains(t, fc4.queryCalls()[0].sql, "IN (NULL)")

	// 查询失败 → "count query failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.queryErrQueue, errors.New("query boom"))
	_, err = newFakeRepository(t, fc5).Count(ctx, "")
	if err == nil || err.Error() != "count query failed" {
		t.Fatalf("want 'count query failed', got %v", err)
	}

	// Scan 失败 → "scan count failed"
	fc6 := newFakeConn()
	fc6.enqueueRows(newFakeRows([]any{uint64(1)}).withScanErr(errors.New("scan boom")))
	_, err = newFakeRepository(t, fc6).Count(ctx, "")
	if err == nil || err.Error() != "scan count failed" {
		t.Fatalf("want 'scan count failed', got %v", err)
	}

	// 迭代错误 → "rows iteration error"
	fc7 := newFakeConn()
	fc7.enqueueRows(newFakeRows().withIterErr(errors.New("iter boom")))
	_, err = newFakeRepository(t, fc7).Count(ctx, "")
	if err == nil || err.Error() != "rows iteration error" {
		t.Fatalf("want 'rows iteration error', got %v", err)
	}

	// 无行 → 返回 0
	fc8 := newFakeConn()
	fc8.enqueueRows(newFakeRows())
	total, err = newFakeRepository(t, fc8).Count(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, int64(0), total)
}

// ---------------------------------------------------------------------------
// ListWithPaging / ListWithPagination
// ---------------------------------------------------------------------------

func TestFakeRepository_ListWithPaging(t *testing.T) {
	ctx := context.Background()

	// client 为 nil / table 为空（guards）
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.ErrorContains(t, err, "table is empty")

	// 成功：Page/PageSize 分页路径（count + list 两次 Query）
	fc := newFakeConn()
	fc.enqueueRows(newFakeRows([]any{uint64(2)})) // COUNT
	fc.enqueueRows(fakeCandleRows(2))             // SELECT
	repo := newFakeRepository(t, fc)

	page := uint32(1)
	size := uint32(10)
	req := &paginationV1.PagingRequest{Page: &page, PageSize: &size}
	res, err := repo.ListWithPaging(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, int64(2), res.Total)
	require.Len(t, res.Items, 2)
	require.NotNil(t, res.Items[0].Symbol)
	assert.Equal(t, "SA", *res.Items[0].Symbol)
	assert.Equal(t, 0.5, *res.Items[0].Open)

	// 两次 Query 的 SQL：COUNT + SELECT
	calls := fc.queryCalls()
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].sql, "SELECT COUNT(1) FROM candles")
	assert.Contains(t, calls[1].sql, "SELECT * FROM candles")
	assert.Contains(t, calls[1].sql, "LIMIT 10")

	// count 失败 → 直接透传
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.queryErrQueue, errors.New("count boom"))
	_, err = newFakeRepository(t, fc2).ListWithPaging(ctx, &paginationV1.PagingRequest{})
	require.Error(t, err)

	// list 失败 → "list query failed"（错误队列：第一次 COUNT 成功、第二次 SELECT 失败）
	fc3 := newFakeConn()
	fc3.enqueueRows(newFakeRows([]any{uint64(2)}))
	fc3.enqueueErr(&fc3.queryErrQueue, nil, errors.New("list boom"))
	_, err = newFakeRepository(t, fc3).ListWithPaging(ctx, &paginationV1.PagingRequest{})
	if err == nil || err.Error() != "list query failed" {
		t.Fatalf("want 'list query failed', got %v", err)
	}

	// Offset/Limit 路径
	fc4 := newFakeConn()
	fc4.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc4.enqueueRows(newFakeRows())
	offset := uint64(20)
	limit := uint32(5)
	_, err = newFakeRepository(t, fc4).ListWithPaging(ctx, &paginationV1.PagingRequest{Offset: &offset, Limit: &limit})
	require.NoError(t, err)
	assert.Contains(t, fc4.queryCalls()[1].sql, "LIMIT 5")
	assert.Contains(t, fc4.queryCalls()[1].sql, "OFFSET 20")

	// Token+Offset 路径
	fc5 := newFakeConn()
	fc5.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc5.enqueueRows(newFakeRows())
	_, err = newFakeRepository(t, fc5).ListWithPaging(ctx, &paginationV1.PagingRequest{
		Token:  trans.Ptr("tok-1"),
		Offset: &offset,
	})
	require.NoError(t, err)

	// NoPaging → 行数兜底 LIMIT
	fc6 := newFakeConn()
	fc6.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc6.enqueueRows(newFakeRows())
	_, err = newFakeRepository(t, fc6).ListWithPaging(ctx, &paginationV1.PagingRequest{NoPaging: Ptr(true)})
	require.NoError(t, err)
	assert.Contains(t, fc6.queryCalls()[1].sql, "LIMIT 10000")

	// FieldMask + OrderBy 路径（AIP 排序串的方向必须小写，大写会解析失败）
	fc7 := newFakeConn()
	fc7.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc7.enqueueRows(newFakeRows())
	req7 := &paginationV1.PagingRequest{
		FieldMask: &fieldmaskpb.FieldMask{Paths: []string{"symbol", "close"}},
		OrderBy:   trans.Ptr("timestamp desc"),
	}
	_, err = newFakeRepository(t, fc7).ListWithPaging(ctx, req7)
	require.NoError(t, err)
	assert.Contains(t, fc7.queryCalls()[1].sql, "ORDER BY")
	assert.Contains(t, fc7.queryCalls()[1].sql, "ORDER BY timestamp DESC")

	// 非法 OrderBy 字符串（大写方向）→ 转换错误透传
	fc8 := newFakeConn()
	req8 := &paginationV1.PagingRequest{OrderBy: trans.Ptr("timestamp DESC")}
	_, err = newFakeRepository(t, fc8).ListWithPaging(ctx, req8)
	assert.ErrorContains(t, err, "invalid format")
}

func TestFakeRepository_ListWithPagination(t *testing.T) {
	ctx := context.Background()

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.ErrorContains(t, err, "table is empty")

	// OffsetBased 路径
	fc := newFakeConn()
	fc.enqueueRows(newFakeRows([]any{uint64(1)}))
	fc.enqueueRows(fakeCandleRows(1))
	repo := newFakeRepository(t, fc)
	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_OffsetBased{
			OffsetBased: &paginationV1.OffsetBasedPagination{Offset: 0, Limit: 10},
		},
	}
	res, err := repo.ListWithPagination(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.Total)
	require.Len(t, res.Items, 1)

	// PageBased 路径
	fc2 := newFakeConn()
	fc2.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc2.enqueueRows(newFakeRows())
	req2 := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_PageBased{
			PageBased: &paginationV1.PageBasedPagination{Page: 2, PageSize: 5},
		},
	}
	_, err = newFakeRepository(t, fc2).ListWithPagination(ctx, req2)
	require.NoError(t, err)
	assert.Contains(t, fc2.queryCalls()[1].sql, "LIMIT 5")
	assert.Contains(t, fc2.queryCalls()[1].sql, "OFFSET 5")

	// TokenBased 路径
	fc3 := newFakeConn()
	fc3.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc3.enqueueRows(newFakeRows())
	req3 := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_TokenBased{
			TokenBased: &paginationV1.TokenBasedPagination{Token: "t", PageSize: 5},
		},
	}
	_, err = newFakeRepository(t, fc3).ListWithPagination(ctx, req3)
	require.NoError(t, err)

	// 默认（未指定分页类型）→ 行数兜底
	fc4 := newFakeConn()
	fc4.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc4.enqueueRows(newFakeRows())
	_, err = newFakeRepository(t, fc4).ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	require.NoError(t, err)
	assert.Contains(t, fc4.queryCalls()[1].sql, "LIMIT 10000")

	// count 失败
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.queryErrQueue, errors.New("count boom"))
	_, err = newFakeRepository(t, fc5).ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	require.Error(t, err)

	// list 失败 → "list query failed"（错误队列：第一次 COUNT 成功、第二次 SELECT 失败）
	fc6 := newFakeConn()
	fc6.enqueueRows(newFakeRows([]any{uint64(0)}))
	fc6.enqueueErr(&fc6.queryErrQueue, nil, errors.New("list boom"))
	_, err = newFakeRepository(t, fc6).ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	if err == nil || err.Error() != "list query failed" {
		t.Fatalf("want 'list query failed', got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Get / Only
// ---------------------------------------------------------------------------

func TestFakeRepository_Get(t *testing.T) {
	ctx := context.Background()

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.Get(ctx, nil, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.Get(ctx, nil, nil)
	assert.ErrorContains(t, err, "table is empty")

	// 成功：qb 为 nil（内部新建 builder）→ SQL 追加 LIMIT 1
	fc := newFakeConn()
	fc.enqueueRows(fakeCandleRows(1))
	repo := newFakeRepository(t, fc)
	got, err := repo.Get(ctx, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.NotNil(t, got.Symbol)
	assert.Equal(t, "SA", *got.Symbol)
	assert.Equal(t, 0.5, *got.Open)

	sqlGot := fc.queryCalls()[0].sql
	assert.Contains(t, sqlGot, "SELECT * FROM candles")
	assert.True(t, len(sqlGot) >= 7 && sqlGot[len(sqlGot)-7:] == "LIMIT 1", "SQL 应追加 LIMIT 1, got %q", sqlGot)

	// 传入已有 qb：重设表名
	fc1 := newFakeConn()
	fc1.enqueueRows(newFakeRows())
	qb := query.NewQueryBuilder("other_table", nil).Where("symbol = ?", "AAPL")
	got, err = newFakeRepository(t, fc1).Get(ctx, qb, nil)
	require.NoError(t, err)
	assert.Nil(t, got) // 无行返回 nil, nil
	assert.Contains(t, fc1.queryCalls()[0].sql, "FROM candles")
	assert.Contains(t, fc1.queryCalls()[0].sql, "symbol = ?")

	// 已知缺陷（产品代码，不在测试中修复）：Get 先调用
	// NormalizeFieldMaskPaths（为路径加反引号），随后 BuildSelector 内部再次
	// NormalizePaths，反引号不再匹配标识符白名单 → 路径整条置空，字段选择
	// 静默失效退化为 SELECT *。此处固定记录该现状行为。
	fc2 := newFakeConn()
	fc2.enqueueRows(newFakeRows())
	_, err = newFakeRepository(t, fc2).Get(ctx, nil, &fieldmaskpb.FieldMask{Paths: []string{"symbol", "close"}})
	require.NoError(t, err)
	assert.NotContains(t, fc2.queryCalls()[0].sql, "`symbol`")
	assert.Contains(t, fc2.queryCalls()[0].sql, "SELECT * FROM candles")

	// 查询失败 → "get query failed"
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.queryErrQueue, errors.New("get boom"))
	_, err = newFakeRepository(t, fc3).Get(ctx, nil, nil)
	if err == nil || err.Error() != "get query failed" {
		t.Fatalf("want 'get query failed', got %v", err)
	}

	// Only 为 Get 的别名
	fc4 := newFakeConn()
	fc4.enqueueRows(fakeCandleRows(1))
	only, err := newFakeRepository(t, fc4).Only(ctx, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, only)
}

// ---------------------------------------------------------------------------
// Create / CreateX
// ---------------------------------------------------------------------------

func TestFakeRepository_Create(t *testing.T) {
	ctx := context.Background()

	dto := &Candle{Symbol: Ptr("NEW"), Open: Ptr(1.1), Close: Ptr(1.2)}

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.Create(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.Create(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fc1 := newFakeConn()
	_, err = newFakeRepository(t, fc1).Create(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	// 成功：INSERT SQL 与参数
	fc := newFakeConn()
	repo := newFakeRepository(t, fc)
	created, err := repo.Create(ctx, dto, nil)
	require.NoError(t, err)
	require.NotNil(t, created)
	require.NotNil(t, created.Symbol)
	assert.Equal(t, "NEW", *created.Symbol)

	exec := fc.lastExec()
	assert.Equal(t, "INSERT INTO candles (timestamp,symbol,open,high,low,close,volume) VALUES (?,?,?,?,?,?,?)", exec.sql)
	require.Len(t, exec.args, 7)
	// 注意：repository 的 Create 直接透传字段值（指针不解包，与 client.Insert 不同）
	require.IsType(t, Ptr(""), exec.args[1])
	assert.Equal(t, "NEW", *(exec.args[1].(*string)))
	require.IsType(t, Ptr(1.1), exec.args[2])
	assert.Equal(t, 1.1, *(exec.args[2].(*float64)))

	// viewMask：仅插入 symbol
	fc2 := newFakeConn()
	_, err = newFakeRepository(t, fc2).Create(ctx, dto, &fieldmaskpb.FieldMask{Paths: []string{"symbol"}})
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO candles (symbol) VALUES (?)", fc2.lastExec().sql)
	require.Len(t, fc2.lastExec().args, 1)
	require.IsType(t, Ptr(""), fc2.lastExec().args[0])
	assert.Equal(t, "NEW", *(fc2.lastExec().args[0].(*string)))

	// Exec 失败 → "create failed"
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.execErrQueue, errors.New("insert boom"))
	_, err = newFakeRepository(t, fc3).Create(ctx, dto, nil)
	if err == nil || err.Error() != "create failed" {
		t.Fatalf("want 'create failed', got %v", err)
	}
}

func TestFakeRepository_CreateX(t *testing.T) {
	ctx := context.Background()
	dto := &Candle{Symbol: Ptr("NEW")}

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.CreateX(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.CreateX(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fc1 := newFakeConn()
	_, err = newFakeRepository(t, fc1).CreateX(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	// 成功 → 受影响行数 1
	fc := newFakeConn()
	n, err := newFakeRepository(t, fc).CreateX(ctx, dto, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Contains(t, fc.lastExec().sql, "INSERT INTO candles")

	// viewMask
	fc2 := newFakeConn()
	n, err = newFakeRepository(t, fc2).CreateX(ctx, dto, &fieldmaskpb.FieldMask{Paths: []string{"symbol"}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "INSERT INTO candles (symbol) VALUES (?)", fc2.lastExec().sql)

	// Exec 失败 → "create failed"
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.execErrQueue, errors.New("insert boom"))
	_, err = newFakeRepository(t, fc3).CreateX(ctx, dto, nil)
	if err == nil || err.Error() != "create failed" {
		t.Fatalf("want 'create failed', got %v", err)
	}
}

// ---------------------------------------------------------------------------
// BatchCreate
// ---------------------------------------------------------------------------

func TestFakeRepository_BatchCreate(t *testing.T) {
	ctx := context.Background()

	dtos := []*Candle{
		{Symbol: Ptr("B1"), Open: Ptr(10.0)},
		{Symbol: Ptr("B2"), Open: Ptr(20.0)},
	}

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.BatchCreate(ctx, dtos, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.BatchCreate(ctx, dtos, nil)
	assert.ErrorContains(t, err, "table is empty")

	// 空列表 → nil, nil
	fc1 := newFakeConn()
	res, err := newFakeRepository(t, fc1).BatchCreate(ctx, []*Candle{}, nil)
	require.NoError(t, err)
	assert.Nil(t, res)

	// 全 nil 元素 → nil, nil
	fc2 := newFakeConn()
	res, err = newFakeRepository(t, fc2).BatchCreate(ctx, []*Candle{nil}, nil)
	require.NoError(t, err)
	assert.Nil(t, res)

	// 成功：单条 INSERT 多行占位符
	fc := newFakeConn()
	repo := newFakeRepository(t, fc)
	res, err = repo.BatchCreate(ctx, dtos, nil)
	require.NoError(t, err)
	require.Len(t, res, 2)
	require.NotNil(t, res[0].Symbol)
	assert.Equal(t, "B1", *res[0].Symbol)

	exec := fc.lastExec()
	assert.Contains(t, exec.sql, "INSERT INTO candles (timestamp,symbol,open,high,low,close,volume)")
	assert.Contains(t, exec.sql, "VALUES (?,?,?,?,?,?,?),(?,?,?,?,?,?,?)")
	require.Len(t, exec.args, 14)
	require.IsType(t, Ptr(""), exec.args[1])
	assert.Equal(t, "B1", *(exec.args[1].(*string)))
	require.IsType(t, Ptr(""), exec.args[8])
	assert.Equal(t, "B2", *(exec.args[8].(*string)))

	// nil 元素被跳过（1 条有效数据）
	fc3 := newFakeConn()
	res, err = newFakeRepository(t, fc3).BatchCreate(ctx, []*Candle{nil, dtos[0]}, nil)
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Contains(t, fc3.lastExec().sql, "VALUES (?,?,?,?,?,?,?)")

	// viewMask：仅插入 symbol
	fc4 := newFakeConn()
	_, err = newFakeRepository(t, fc4).BatchCreate(ctx, dtos, &fieldmaskpb.FieldMask{Paths: []string{"symbol"}})
	require.NoError(t, err)
	assert.Contains(t, fc4.lastExec().sql, "INSERT INTO candles (symbol)")

	// Exec 失败 → "batch create failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("batch boom"))
	_, err = newFakeRepository(t, fc5).BatchCreate(ctx, dtos, nil)
	if err == nil || err.Error() != "batch create failed" {
		t.Fatalf("want 'batch create failed', got %v", err)
	}

	// tenant 实体 + 缺身份 → fail-closed
	fc6 := newFakeConn()
	tenantRepo := NewRepository[scopedEntity, scopedEntity](
		newFakeClient(fc6), mapper.NewCopierMapper[scopedEntity, scopedEntity](), "scoped", nil,
	)
	_, err = tenantRepo.BatchCreate(ctx, []*scopedEntity{{Name: "x"}}, nil)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

// ---------------------------------------------------------------------------
// Update / UpdateX
// ---------------------------------------------------------------------------

func TestFakeRepository_Update(t *testing.T) {
	ctx := context.Background()

	dto := &fakeUserEntity{ID: 5, Name: "alice", Age: Ptr(int32(30))}

	// guards
	nilRepo := NewRepository[fakeUserEntity, fakeUserEntity](nil, nil, "users", nil)
	_, err := nilRepo.Update(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := NewRepository[fakeUserEntity, fakeUserEntity](newFakeClient(fc0), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil)
	r0.table = ""
	_, err = r0.Update(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fc1 := newFakeConn()
	rDtoNil := NewRepository[fakeUserEntity, fakeUserEntity](newFakeClient(fc1), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil)
	_, err = rDtoNil.Update(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	// 无主键（Candle 无 id/pk）→ 报错
	fc2 := newFakeConn()
	_, err = newFakeRepository(t, fc2).Update(ctx, &Candle{Symbol: Ptr("x")}, nil)
	assert.ErrorContains(t, err, "primary key field not found")

	// 成功：Exec(UPDATE) + Query(读回)
	fc := newFakeConn()
	fc.enqueueRows(&fakeRows{rows: []any{&fakeUserEntity{ID: 5, Name: "alice", Age: Ptr(int32(30))}}})
	repo := NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	)
	updated, err := repo.Update(ctx, dto, nil)
	require.NoError(t, err)
	require.NotNil(t, updated)
	assert.Equal(t, int64(5), updated.ID)
	require.NotNil(t, updated.Name)
	assert.Equal(t, "alice", updated.Name)

	// 第一步：ALTER TABLE ... UPDATE ... WHERE id = ?
	// （无 updateMask 时跳过零值字段：note 为 nil 指针被跳过）
	execs := fc.execCalls()
	require.Len(t, execs, 1)
	assert.Equal(t, "ALTER TABLE users UPDATE name = ?, age = ? WHERE id = ?", execs[0].sql)
	require.Len(t, execs[0].args, 3)
	assert.Equal(t, "alice", execs[0].args[0])
	require.IsType(t, Ptr(int32(0)), execs[0].args[1])
	assert.Equal(t, int32(30), *(execs[0].args[1].(*int32)))
	assert.Equal(t, int64(5), execs[0].args[2])

	// updateMask 覆盖 name 与 note（非零值）→ 两列均更新
	fcMasked := newFakeConn()
	rMasked := NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fcMasked), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	)
	note := "n1"
	_, err = rMasked.Update(ctx, &fakeUserEntity{ID: 5, Name: "alice", Note: &note},
		&fieldmaskpb.FieldMask{Paths: []string{"name", "note"}})
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE users UPDATE name = ?, note = ? WHERE id = ?", fcMasked.lastExec().sql)
	require.Len(t, fcMasked.lastExec().args, 3)
	require.IsType(t, Ptr(""), fcMasked.lastExec().args[1])
	assert.Equal(t, "n1", *(fcMasked.lastExec().args[1].(*string)))

	// 第二步：SELECT * ... LIMIT 1（读回）
	calls := fc.queryCalls()
	require.Len(t, calls, 1)
	assert.Equal(t, "SELECT * FROM users WHERE id = ? LIMIT 1", calls[0].sql)
	require.Len(t, calls[0].args, 1)
	assert.Equal(t, int64(5), calls[0].args[0])

	// updateMask：仅更新 name
	fc3 := newFakeConn()
	fc3.enqueueRows(newFakeRows())
	r3 := NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc3), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	)
	_, err = r3.Update(ctx, dto, &fieldmaskpb.FieldMask{Paths: []string{"name"}})
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE users UPDATE name = ? WHERE id = ?", fc3.lastExec().sql)

	// 无 mask 且全部零值 → "no columns to update"
	fc4 := newFakeConn()
	_, err = NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc4), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	).Update(ctx, &fakeUserEntity{ID: 1}, nil)
	if err == nil || err.Error() != "no columns to update" {
		t.Fatalf("want 'no columns to update', got %v", err)
	}

	// Exec 失败 → "update failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("update boom"))
	_, err = NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc5), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	).Update(ctx, dto, nil)
	if err == nil || err.Error() != "update failed" {
		t.Fatalf("want 'update failed', got %v", err)
	}

	// 读回查询失败 → "read updated record failed"
	fc6 := newFakeConn()
	fc6.enqueueErr(&fc6.queryErrQueue, errors.New("read boom"))
	_, err = NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc6), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	).Update(ctx, dto, nil)
	if err == nil || err.Error() != "read updated record failed" {
		t.Fatalf("want 'read updated record failed', got %v", err)
	}

	// 读回无行 → nil, nil
	fc7 := newFakeConn()
	fc7.enqueueRows(newFakeRows())
	updated, err = NewRepository[fakeUserEntity, fakeUserEntity](
		newFakeClient(fc7), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
	).Update(ctx, dto, nil)
	require.NoError(t, err)
	assert.Nil(t, updated)
}

func TestFakeRepository_UpdateX(t *testing.T) {
	ctx := context.Background()
	dto := &fakeUserEntity{ID: 5, Name: "bob"}

	r := func(fc *fakeConn) *Repository[fakeUserEntity, fakeUserEntity] {
		return NewRepository[fakeUserEntity, fakeUserEntity](
			newFakeClient(fc), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
		)
	}

	// guards
	nilRepo := NewRepository[fakeUserEntity, fakeUserEntity](nil, nil, "users", nil)
	_, err := nilRepo.UpdateX(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := r(fc0)
	r0.table = ""
	_, err = r0.UpdateX(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fcNil := newFakeConn()
	_, err = r(fcNil).UpdateX(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	fc2 := newFakeConn()
	_, err = newFakeRepository(t, fc2).UpdateX(ctx, &Candle{Symbol: Ptr("x")}, nil)
	assert.ErrorContains(t, err, "primary key field not found")

	// 成功 → 1
	fc := newFakeConn()
	n, err := r(fc).UpdateX(ctx, dto, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "ALTER TABLE users UPDATE name = ? WHERE id = ?", fc.lastExec().sql)

	// 全零值 → "no columns to update"
	fc3 := newFakeConn()
	_, err = r(fc3).UpdateX(ctx, &fakeUserEntity{ID: 1}, nil)
	if err == nil || err.Error() != "no columns to update" {
		t.Fatalf("want 'no columns to update', got %v", err)
	}

	// updateMask 路径
	fc4 := newFakeConn()
	n, err = r(fc4).UpdateX(ctx, dto, &fieldmaskpb.FieldMask{Paths: []string{"age"}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// Exec 失败 → "update failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("update boom"))
	_, err = r(fc5).UpdateX(ctx, dto, nil)
	if err == nil || err.Error() != "update failed" {
		t.Fatalf("want 'update failed', got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Upsert / UpsertX
// ---------------------------------------------------------------------------

func TestFakeRepository_Upsert(t *testing.T) {
	ctx := context.Background()
	dto := &fakeUserEntity{ID: 9, Name: "carol", Age: Ptr(int32(20))}

	r := func(fc *fakeConn) *Repository[fakeUserEntity, fakeUserEntity] {
		return NewRepository[fakeUserEntity, fakeUserEntity](
			newFakeClient(fc), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
		)
	}

	// guards
	nilRepo := NewRepository[fakeUserEntity, fakeUserEntity](nil, nil, "users", nil)
	_, err := nilRepo.Upsert(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := r(fc0)
	r0.table = ""
	_, err = r0.Upsert(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fcNil := newFakeConn()
	_, err = r(fcNil).Upsert(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	// 插入成功 → 直接返回 DTO（仅一次 Exec）
	fc := newFakeConn()
	res, err := r(fc).Upsert(ctx, dto, nil)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, int64(9), res.ID)
	require.Len(t, fc.execCalls(), 1)
	assert.Contains(t, fc.execCalls()[0].sql, "INSERT INTO users (id,name,age,note)")

	// 插入失败 → 转 UPDATE 成功 → 读回返回 DTO
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.execErrQueue, errors.New("dup key")) // INSERT 失败
	fc2.enqueueRows(&fakeRows{rows: []any{&fakeUserEntity{ID: 9, Name: "carol"}}})
	res, err = r(fc2).Upsert(ctx, dto, nil)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Len(t, fc2.execCalls(), 2)
	assert.Contains(t, fc2.execCalls()[1].sql, "ALTER TABLE users UPDATE")

	// 插入失败且无主键 → 报错
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.execErrQueue, errors.New("dup key"))
	_, err = newFakeRepository(t, fc3).Upsert(ctx, &Candle{Symbol: Ptr("x")}, nil)
	if err == nil || err.Error() != "upsert failed and primary key not found" {
		t.Fatalf("want 'upsert failed and primary key not found', got %v", err)
	}

	// 插入失败且无非主键字段可更新 → "no columns to update"
	fc4 := newFakeConn()
	fc4.enqueueErr(&fc4.execErrQueue, errors.New("dup key"))
	_, err = r(fc4).Upsert(ctx, &fakeUserEntity{ID: 9}, nil)
	if err == nil || err.Error() != "no columns to update" {
		t.Fatalf("want 'no columns to update', got %v", err)
	}

	// 插入失败且 UPDATE 也失败 → "upsert update failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("dup key"), errors.New("update boom"))
	_, err = r(fc5).Upsert(ctx, dto, nil)
	if err == nil || err.Error() != "upsert update failed" {
		t.Fatalf("want 'upsert update failed', got %v", err)
	}

	// 读回失败 → "read upserted record failed"
	fc6 := newFakeConn()
	fc6.enqueueErr(&fc6.execErrQueue, errors.New("dup key"))
	fc6.enqueueErr(&fc6.queryErrQueue, errors.New("read boom"))
	_, err = r(fc6).Upsert(ctx, dto, nil)
	if err == nil || err.Error() != "read upserted record failed" {
		t.Fatalf("want 'read upserted record failed', got %v", err)
	}

	// 读回无行 → nil, nil
	fc7 := newFakeConn()
	fc7.enqueueErr(&fc7.execErrQueue, errors.New("dup key"))
	fc7.enqueueRows(newFakeRows())
	res, err = r(fc7).Upsert(ctx, dto, nil)
	require.NoError(t, err)
	assert.Nil(t, res)
}

func TestFakeRepository_UpsertX(t *testing.T) {
	ctx := context.Background()
	dto := &fakeUserEntity{ID: 9, Name: "dave"}

	r := func(fc *fakeConn) *Repository[fakeUserEntity, fakeUserEntity] {
		return NewRepository[fakeUserEntity, fakeUserEntity](
			newFakeClient(fc), mapper.NewCopierMapper[fakeUserEntity, fakeUserEntity](), "users", nil,
		)
	}

	// guards
	nilRepo := NewRepository[fakeUserEntity, fakeUserEntity](nil, nil, "users", nil)
	_, err := nilRepo.UpsertX(ctx, dto, nil)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := r(fc0)
	r0.table = ""
	_, err = r0.UpsertX(ctx, dto, nil)
	assert.ErrorContains(t, err, "table is empty")

	fcNil := newFakeConn()
	_, err = r(fcNil).UpsertX(ctx, nil, nil)
	assert.ErrorContains(t, err, "dto is nil")

	// 插入成功 → 1
	fc := newFakeConn()
	n, err := r(fc).UpsertX(ctx, dto, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	require.Len(t, fc.execCalls(), 1)
	assert.Contains(t, fc.execCalls()[0].sql, "INSERT INTO users")

	// 插入失败 → UPDATE 成功 → 1
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.execErrQueue, errors.New("dup key"))
	n, err = r(fc2).UpsertX(ctx, dto, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	require.Len(t, fc2.execCalls(), 2)
	assert.Contains(t, fc2.execCalls()[1].sql, "ALTER TABLE users UPDATE")

	// 插入失败且无主键 → 报错
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.execErrQueue, errors.New("dup key"))
	_, err = newFakeRepository(t, fc3).UpsertX(ctx, &Candle{Symbol: Ptr("x")}, nil)
	if err == nil || err.Error() != "upsert failed and primary key not found" {
		t.Fatalf("want 'upsert failed and primary key not found', got %v", err)
	}

	// 插入失败且无更新列 → "no columns to update"
	fc4 := newFakeConn()
	fc4.enqueueErr(&fc4.execErrQueue, errors.New("dup key"))
	_, err = r(fc4).UpsertX(ctx, &fakeUserEntity{ID: 9}, nil)
	if err == nil || err.Error() != "no columns to update" {
		t.Fatalf("want 'no columns to update', got %v", err)
	}

	// 插入失败且 UPDATE 失败 → "upsert update failed"
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("dup key"), errors.New("update boom"))
	_, err = r(fc5).UpsertX(ctx, dto, nil)
	if err == nil || err.Error() != "upsert update failed" {
		t.Fatalf("want 'upsert update failed', got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Delete / SoftDelete
// ---------------------------------------------------------------------------

func TestFakeRepository_Delete(t *testing.T) {
	ctx := context.Background()

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.Delete(ctx, true)
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.Delete(ctx, true)
	assert.ErrorContains(t, err, "table is empty")

	// 硬删除（TRUNCATE）成功
	fc := newFakeConn()
	n, err := newFakeRepository(t, fc).Delete(ctx, true)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "TRUNCATE TABLE candles", fc.lastExec().sql)

	// 硬删除失败
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.execErrQueue, errors.New("truncate boom"))
	_, err = newFakeRepository(t, fc2).Delete(ctx, true)
	if err == nil || err.Error() != "delete failed" {
		t.Fatalf("want 'delete failed', got %v", err)
	}

	// 软删除但实体无 deleted_at → 报错
	fc3 := newFakeConn()
	_, err = newFakeRepository(t, fc3).Delete(ctx, false)
	if err == nil || err.Error() != "soft delete not supported: deleted_at field not found on entity" {
		t.Fatalf("want soft-delete unsupported error, got %v", err)
	}

	// 软删除成功（deleted_at 字段存在，非租户实体）
	fc4 := newFakeConn()
	softRepo := NewRepository[fakePlainSoftEntity, fakePlainSoftEntity](
		newFakeClient(fc4), mapper.NewCopierMapper[fakePlainSoftEntity, fakePlainSoftEntity](), "soft_t", nil,
	)
	n, err = softRepo.Delete(ctx, false)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "ALTER TABLE soft_t UPDATE deleted_at = now() WHERE 1", fc4.lastExec().sql)

	// 软删除失败
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("mutation boom"))
	softRepo5 := NewRepository[fakePlainSoftEntity, fakePlainSoftEntity](
		newFakeClient(fc5), mapper.NewCopierMapper[fakePlainSoftEntity, fakePlainSoftEntity](), "soft_t", nil,
	)
	_, err = softRepo5.Delete(ctx, false)
	if err == nil || err.Error() != "delete failed" {
		t.Fatalf("want 'delete failed', got %v", err)
	}
}

func TestFakeRepository_Delete_TenantScoped(t *testing.T) {
	ctx := context.Background()

	// tenant 实体硬删除（TRUNCATE）在租户业务视图下被拒绝
	fc := newFakeConn()
	tenantRepo := NewRepository[scopedEntity, scopedEntity](
		newFakeClient(fc), mapper.NewCopierMapper[scopedEntity, scopedEntity](), "scoped", nil,
	)
	tenantCtx := viewer.WithContext(ctx, testEnforceViewer{tid: 7})
	_, err := tenantRepo.Delete(tenantCtx, true)
	if err == nil || err.Error() != "hard delete (truncate) not allowed in tenant context on tenant-scoped table" {
		t.Fatalf("want truncate-not-allowed error, got %v", err)
	}

	// 平台视图放行 TRUNCATE
	fc2 := newFakeConn()
	tenantRepo2 := NewRepository[scopedEntity, scopedEntity](
		newFakeClient(fc2), mapper.NewCopierMapper[scopedEntity, scopedEntity](), "scoped", nil,
	)
	platformCtx := viewer.WithContext(ctx, testEnforceViewer{tid: 0, platform: true})
	n, err := tenantRepo2.Delete(platformCtx, true)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "TRUNCATE TABLE scoped", fc2.lastExec().sql)

	// tenant 实体软删除：WHERE 追加 tenant_id 谓词与参数
	fc3 := newFakeConn()
	softTenantRepo := NewRepository[fakeSoftDeleteEntity, fakeSoftDeleteEntity](
		newFakeClient(fc3), mapper.NewCopierMapper[fakeSoftDeleteEntity, fakeSoftDeleteEntity](), "soft_t", nil,
	)
	n, err = softTenantRepo.Delete(tenantCtx, false)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "ALTER TABLE soft_t UPDATE deleted_at = now() WHERE 1 AND tenant_id = ?", fc3.lastExec().sql)
	require.Len(t, fc3.lastExec().args, 1)
	assert.Equal(t, int64(7), fc3.lastExec().args[0])

	// tenant 实体缺身份 → fail-closed
	fc4 := newFakeConn()
	softTenantRepo4 := NewRepository[fakeSoftDeleteEntity, fakeSoftDeleteEntity](
		newFakeClient(fc4), mapper.NewCopierMapper[fakeSoftDeleteEntity, fakeSoftDeleteEntity](), "soft_t", nil,
	)
	_, err = softTenantRepo4.Delete(ctx, false)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestFakeRepository_SoftDelete(t *testing.T) {
	ctx := context.Background()

	// SoftDelete 即 Delete(ctx, false)
	fc := newFakeConn()
	n, err := NewRepository[fakePlainSoftEntity, fakePlainSoftEntity](
		newFakeClient(fc), mapper.NewCopierMapper[fakePlainSoftEntity, fakePlainSoftEntity](), "soft_t", nil,
	).SoftDelete(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Contains(t, fc.lastExec().sql, "UPDATE deleted_at = now()")
}

// ---------------------------------------------------------------------------
// Exists
// ---------------------------------------------------------------------------

func TestFakeRepository_Exists(t *testing.T) {
	ctx := context.Background()

	// guards
	nilRepo := NewRepository[Candle, Candle](nil, nil, "candles", nil)
	_, err := nilRepo.Exists(ctx, "")
	assert.ErrorContains(t, err, "clickhouse client is nil")

	fc0 := newFakeConn()
	r0 := newFakeRepository(t, fc0)
	r0.table = ""
	_, err = r0.Exists(ctx, "")
	assert.ErrorContains(t, err, "table is empty")

	// 存在
	fc := newFakeConn()
	fc.enqueueQueryRows(&fakeRow{val: uint8(1)})
	exists, err := newFakeRepository(t, fc).Exists(ctx, "symbol = ?", "AAPL")
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, "SELECT 1 FROM candles WHERE symbol = ? LIMIT 1", fc.queryRows[0].sql)

	// 自带 WHERE 前缀
	fc1 := newFakeConn()
	fc1.enqueueQueryRows(&fakeRow{val: uint8(1)})
	_, err = newFakeRepository(t, fc1).Exists(ctx, "WHERE symbol = 'x'")
	require.NoError(t, err)
	assert.Equal(t, "SELECT 1 FROM candles WHERE symbol = 'x' LIMIT 1", fc1.queryRows[0].sql)

	// 空条件
	fc2 := newFakeConn()
	fc2.enqueueQueryRows(&fakeRow{val: uint8(1)})
	_, err = newFakeRepository(t, fc2).Exists(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, "SELECT 1 FROM candles LIMIT 1", fc2.queryRows[0].sql)

	// 单切片参数展开
	fc3 := newFakeConn()
	fc3.enqueueQueryRows(&fakeRow{val: uint8(1)})
	_, err = newFakeRepository(t, fc3).Exists(ctx, "symbol IN (?)", []string{"A", "B"})
	require.NoError(t, err)
	require.Len(t, fc3.queryRows[0].args, 2)

	// sql.ErrNoRows → false, nil
	fc4 := newFakeConn()
	fc4.enqueueQueryRows(&fakeRow{scanErr: sql.ErrNoRows})
	exists, err = newFakeRepository(t, fc4).Exists(ctx, "")
	require.NoError(t, err)
	assert.False(t, exists)

	// 错误串含 "no rows" → false, nil
	fc5 := newFakeConn()
	fc5.enqueueQueryRows(&fakeRow{scanErr: errors.New("no rows in result")})
	exists, err = newFakeRepository(t, fc5).Exists(ctx, "")
	require.NoError(t, err)
	assert.False(t, exists)

	// 错误串含 "not found" → false, nil
	fc6 := newFakeConn()
	fc6.enqueueQueryRows(&fakeRow{scanErr: errors.New("row not found")})
	exists, err = newFakeRepository(t, fc6).Exists(ctx, "")
	require.NoError(t, err)
	assert.False(t, exists)

	// 其他错误 → "exists query failed"
	fc7 := newFakeConn()
	fc7.enqueueQueryRows(&fakeRow{scanErr: errors.New("conn closed")})
	_, err = newFakeRepository(t, fc7).Exists(ctx, "")
	if err == nil || err.Error() != "exists query failed" {
		t.Fatalf("want 'exists query failed', got %v", err)
	}
}

// ---------------------------------------------------------------------------
// SearchByVector（vector.go 的执行路径）
// ---------------------------------------------------------------------------

func TestFakeRepository_SearchByVector(t *testing.T) {
	ctx := context.Background()

	// mapper 为 nil → "mapper is nil"
	fc0 := newFakeConn()
	r0 := NewRepository[string, testVectorEntity](newFakeClient(fc0), nil, "vectors", nil)
	_, err := r0.SearchByVector(ctx, "", &vector.Query{Field: "embedding", Vector: []float32{1, 0}, TopK: 1})
	assert.ErrorContains(t, err, "mapper is nil")

	// table 为空
	r1 := NewRepository[string, testVectorEntity](newFakeClient(newFakeConn()), mapper.NewCopierMapper[string, testVectorEntity](), "", nil)
	_, err = r1.SearchByVector(ctx, "", &vector.Query{Field: "embedding", Vector: []float32{1, 0}, TopK: 1})
	assert.ErrorContains(t, err, "table is empty")

	// 成功（余弦度量）：命中 + 分数换算
	fc := newFakeConn()
	fc.enqueueRows(newFakeRows(
		&testVectorEntity{ID: 1, Embedding: []float32{1, 0, 0}},
		&testVectorEntity{ID: 2, Embedding: []float32{0, 1, 0}},
	))
	repo := NewRepository[testVectorEntity, testVectorEntity](
		newFakeClient(fc), mapper.NewCopierMapper[testVectorEntity, testVectorEntity](), "vectors", nil,
	)
	res, err := repo.SearchByVector(ctx, "tenant_id = ?", &vector.Query{
		Field: "embedding", Vector: []float32{1, 0, 0}, TopK: 5,
	}, "t1")
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, int64(2), res.Total)
	require.Len(t, res.Hits, 2)
	// 同向向量距离 0 → score 1；正交向量距离 1 → score 0
	assert.InDelta(t, 1.0, res.Hits[0].Score, 1e-9)
	assert.InDelta(t, 0.0, res.Hits[1].Score, 1e-9)
	require.NotNil(t, res.Hits[0].Value)
	assert.Equal(t, int64(1), res.Hits[0].Value.ID)

	// 查询 SQL：距离函数 + LIMIT
	call := fc.queryCalls()[0]
	assert.Contains(t, call.sql, "ORDER BY cosineDistance(`embedding`, [1,0,0])")
	assert.Contains(t, call.sql, "LIMIT 5")

	// 内积度量：score = dotProduct
	fc2 := newFakeConn()
	fc2.enqueueRows(newFakeRows(&testVectorEntity{ID: 3, Embedding: []float32{2, 2}}))
	repo2 := NewRepository[testVectorEntity, testVectorEntity](
		newFakeClient(fc2), mapper.NewCopierMapper[testVectorEntity, testVectorEntity](), "vectors", nil,
	)
	res, err = repo2.SearchByVector(ctx, "", &vector.Query{Field: "embedding", Vector: []float32{1, 1}, TopK: 1, Metric: "dot"})
	require.NoError(t, err)
	require.Len(t, res.Hits, 1)
	assert.InDelta(t, 4.0, res.Hits[0].Score, 1e-9)

	// 查询失败 → "vector search failed"
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.queryErrQueue, errors.New("query boom"))
	repo3 := NewRepository[testVectorEntity, testVectorEntity](
		newFakeClient(fc3), mapper.NewCopierMapper[testVectorEntity, testVectorEntity](), "vectors", nil,
	)
	_, err = repo3.SearchByVector(ctx, "", &vector.Query{Field: "embedding", Vector: []float32{1}, TopK: 1})
	if err == nil || err.Error() != "vector search failed" {
		t.Fatalf("want 'vector search failed', got %v", err)
	}
}

// 保证 sql 包被引用（Exists 的 ErrNoRows 判断）
var _ = sql.ErrNoRows
