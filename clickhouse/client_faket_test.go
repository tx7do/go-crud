package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	clickhouseV2 "github.com/ClickHouse/clickhouse-go/v2"
	driverV2 "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/viewer"
)

// ---------------------------------------------------------------------------
// client.go 各包装方法的离线测试：通过脚本化 fakeConn 驱动成功与错误两条路径。
// ---------------------------------------------------------------------------

func TestFakeClient_Close(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil：应安静返回，不 panic
	nilCli := &Client{}
	nilCli.Close()

	// 正常关闭
	fc := newFakeConn()
	cli := newFakeClient(fc)
	cli.Close()
	assert.Equal(t, 1, fc.closeCalls())

	// 关闭失败：仅记录日志，不 panic
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.closeErrQueue, errors.New("close boom"))
	newFakeClient(fc2).Close()
	assert.Equal(t, 1, fc2.closeCalls())

	_ = ctx
}

func TestFakeClient_GetServerVersion(t *testing.T) {
	// conn 为 nil
	nilCli := &Client{}
	assert.Empty(t, nilCli.GetServerVersion())

	// 成功（GetServerVersion 返回 ServerHandshake.String() 完整描述）
	fc := newFakeConn()
	cli := newFakeClient(fc)
	version := cli.GetServerVersion()
	assert.Contains(t, version, "ClickHouse")
	assert.Contains(t, version, "24.3.1")

	// 出错
	fc2 := newFakeConn()
	fc2.serverVersionErr = errors.New("handshake failed")
	assert.Empty(t, newFakeClient(fc2).GetServerVersion())
}

func TestFakeClient_CheckConnection(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.CheckConnection(ctx); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// ping 成功
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.CheckConnection(ctx))
	assert.Equal(t, 1, fc.pingCalls())

	// ping 失败
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.pingErrQueue, errors.New("ping boom"))
	if err := newFakeClient(fc2).CheckConnection(ctx); !errors.Is(err, ErrPingFailed) {
		t.Fatalf("want ErrPingFailed, got %v", err)
	}
}

func TestFakeClient_Query_Guards(t *testing.T) {
	ctx := context.Background()
	creator := func() any { return &Candle{} }

	// conn 为 nil
	nilCli := &Client{}
	var out []any
	if err := nilCli.Query(ctx, creator, &out, "SELECT 1"); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// creator 为 nil
	fc := newFakeConn()
	cli := newFakeClient(fc)
	if err := cli.Query(ctx, nil, &out, "SELECT 1"); !errors.Is(err, ErrCreatorFunctionNil) {
		t.Fatalf("want ErrCreatorFunctionNil, got %v", err)
	}

	// results 为 nil
	if err := cli.Query(ctx, creator, nil, "SELECT 1"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("want ErrInvalidArgument, got %v", err)
	}
}

func TestFakeClient_Query_Success(t *testing.T) {
	ctx := context.Background()
	fc := newFakeConn()

	ts := time.Now().UTC().Truncate(time.Millisecond)
	fc.enqueueRows(newFakeRows(
		&Candle{Timestamp: Ptr(ts), Symbol: Ptr("AAPL"), Open: Ptr(1.5), High: Ptr(2.0), Low: Ptr(1.0), Close: Ptr(1.8), Volume: Ptr(100.0)},
		&Candle{Timestamp: Ptr(ts), Symbol: Ptr("GOOG"), Open: Ptr(2.5), High: Ptr(3.0), Low: Ptr(2.0), Close: Ptr(2.8), Volume: Ptr(200.0)},
	))

	cli := newFakeClient(fc)
	var results []any
	creator := func() any { return &Candle{} }

	// 单切片参数应被展开为多个独立参数
	err := cli.Query(ctx, creator, &results, "SELECT * FROM candles WHERE symbol IN (?)", []any{"AAPL", "GOOG"})
	require.NoError(t, err)

	require.Len(t, results, 2)
	c0 := results[0].(*Candle)
	require.NotNil(t, c0.Symbol)
	assert.Equal(t, "AAPL", *c0.Symbol)
	assert.Equal(t, 1.8, *c0.Close)
	c1 := results[1].(*Candle)
	require.NotNil(t, c1.Symbol)
	assert.Equal(t, "GOOG", *c1.Symbol)

	// 记录的调用：SQL 与展开后的参数
	calls := fc.queryCalls()
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].sql, "SELECT * FROM candles")
	require.Len(t, calls[0].args, 2)
	assert.Equal(t, "AAPL", calls[0].args[0])
	assert.Equal(t, "GOOG", calls[0].args[1])

	// rows 应已被 Close
	rowsList := fc.returnedRows()
	require.Len(t, rowsList, 1)
	fr, ok := rowsList[0].(*fakeRows)
	require.True(t, ok)
	assert.True(t, fr.isClosed())
}

func TestFakeClient_Query_Errors(t *testing.T) {
	ctx := context.Background()
	creator := func() any { return &Candle{} }

	// 驱动返回查询错误
	fc := newFakeConn()
	fc.enqueueErr(&fc.queryErrQueue, errors.New("query boom"))
	var results []any
	if err := newFakeClient(fc).Query(ctx, creator, &results, "SELECT 1"); !errors.Is(err, ErrQueryExecutionFailed) {
		t.Fatalf("want ErrQueryExecutionFailed, got %v", err)
	}

	// ScanStruct 失败
	fc2 := newFakeConn()
	badRows := newFakeRows(&Candle{Symbol: Ptr("x")}).withScanErr(errors.New("scan boom"))
	fc2.enqueueRows(badRows)
	results = nil
	if err := newFakeClient(fc2).Query(ctx, creator, &results, "SELECT 1"); !errors.Is(err, ErrRowScanFailed) {
		t.Fatalf("want ErrRowScanFailed, got %v", err)
	}

	// 迭代错误（rows.Err()）
	fc3 := newFakeConn()
	fc3.enqueueRows(newFakeRows().withIterErr(errors.New("iter boom")))
	results = nil
	if err := newFakeClient(fc3).Query(ctx, creator, &results, "SELECT 1"); !errors.Is(err, ErrRowsIterationError) {
		t.Fatalf("want ErrRowsIterationError, got %v", err)
	}

	// 空结果集：成功且无行
	fc4 := newFakeConn()
	fc4.enqueueRows(newFakeRows())
	results = nil
	require.NoError(t, newFakeClient(fc4).Query(ctx, creator, &results, "SELECT 1"))
	assert.Empty(t, results)
}

func TestFakeClient_QueryRow(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	var dest Candle
	if err := nilCli.QueryRow(ctx, &dest, "SELECT 1"); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功
	fc := newFakeConn()
	fc.enqueueQueryRows(&fakeRow{struct_: &Candle{Symbol: Ptr("AAPL"), Close: Ptr(101.5)}})
	cli := newFakeClient(fc)
	var got Candle
	require.NoError(t, cli.QueryRow(ctx, &got, "SELECT * FROM candles WHERE symbol = ?", "AAPL"))
	require.NotNil(t, got.Symbol)
	assert.Equal(t, "AAPL", *got.Symbol)
	assert.Equal(t, 101.5, *got.Close)

	// 驱动返回 nil row → ErrRowNotFound
	fc2 := newFakeConn()
	fc2.enqueueQueryRows(nil)
	if err := newFakeClient(fc2).QueryRow(ctx, &dest, "SELECT 1"); !errors.Is(err, ErrRowNotFound) {
		t.Fatalf("want ErrRowNotFound, got %v", err)
	}

	// ScanStruct 失败 → ErrRowScanFailed
	fc3 := newFakeConn()
	fc3.enqueueQueryRows(&fakeRow{scanErr: errors.New("scan boom")})
	if err := newFakeClient(fc3).QueryRow(ctx, &dest, "SELECT 1"); !errors.Is(err, ErrRowScanFailed) {
		t.Fatalf("want ErrRowScanFailed, got %v", err)
	}

	// 无脚本：默认 sql.ErrNoRows → ErrRowScanFailed
	fc4 := newFakeConn()
	if err := newFakeClient(fc4).QueryRow(ctx, &dest, "SELECT 1"); !errors.Is(err, ErrRowScanFailed) {
		t.Fatalf("want ErrRowScanFailed, got %v", err)
	}
}

func TestFakeClient_Select(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	var out []Candle
	if err := nilCli.Select(ctx, &out, "SELECT 1"); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功（Select 只校验错误，数据填充由驱动完成）
	fc := newFakeConn()
	require.NoError(t, newFakeClient(fc).Select(ctx, &out, "SELECT * FROM candles"))
	calls := fc.selectCalls()
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].sql, "SELECT * FROM candles")

	// 失败 → ErrQueryExecutionFailed
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.selectErrQueue, errors.New("select boom"))
	if err := newFakeClient(fc2).Select(ctx, &out, "SELECT 1"); !errors.Is(err, ErrQueryExecutionFailed) {
		t.Fatalf("want ErrQueryExecutionFailed, got %v", err)
	}
}

func TestFakeClient_Exec(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.Exec(ctx, "DROP TABLE x"); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功
	fc := newFakeConn()
	require.NoError(t, newFakeClient(fc).Exec(ctx, "DROP TABLE candles"))
	calls := fc.execCalls()
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].sql, "DROP TABLE candles")

	// 失败 → ErrExecutionFailed
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.execErrQueue, errors.New("exec boom"))
	if err := newFakeClient(fc2).Exec(ctx, "DROP TABLE candles"); !errors.Is(err, ErrExecutionFailed) {
		t.Fatalf("want ErrExecutionFailed, got %v", err)
	}
}

func TestFakeClient_Insert(t *testing.T) {
	ctx := context.Background()
	ts := time.Now().UTC().Truncate(time.Millisecond)

	// conn 为 nil
	nilCli := &Client{}
	candle := &Candle{Timestamp: Ptr(ts), Symbol: Ptr("AAPL"), Open: Ptr(100.5)}
	if err := nilCli.Insert(ctx, "candles", candle); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功：SQL 含列名，指针参数被解包为基本类型值
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.Insert(ctx, "candles", candle))

	exec := fc.lastExec()
	assert.Contains(t, exec.sql, "INSERT INTO candles (timestamp, symbol, open, high, low, close, volume)")
	assert.Contains(t, exec.sql, "VALUES (?, ?, ?, ?, ?, ?, ?)")
	require.Len(t, exec.args, 7)
	// *string / *float64 应被解包为 string / float64
	require.IsType(t, "", exec.args[1])
	assert.Equal(t, "AAPL", exec.args[1])
	require.IsType(t, float64(0), exec.args[2])
	assert.Equal(t, 100.5, exec.args[2])

	// prepareInsertData 失败（非指针）→ ErrPrepareInsertDataFailed
	fc2 := newFakeConn()
	if err := newFakeClient(fc2).Insert(ctx, "candles", Candle{Symbol: Ptr("x")}); !errors.Is(err, ErrPrepareInsertDataFailed) {
		t.Fatalf("want ErrPrepareInsertDataFailed, got %v", err)
	}

	// Exec 失败 → ErrInsertFailed
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.execErrQueue, errors.New("insert boom"))
	if err := newFakeClient(fc3).Insert(ctx, "candles", candle); !errors.Is(err, ErrInsertFailed) {
		t.Fatalf("want ErrInsertFailed, got %v", err)
	}
}

func TestFakeClient_InsertMany(t *testing.T) {
	ctx := context.Background()
	ts := time.Now().UTC().Truncate(time.Millisecond)

	newCandle := func(sym string) *Candle {
		return &Candle{Timestamp: Ptr(ts), Symbol: Ptr(sym), Open: Ptr(1.0), High: Ptr(2.0), Low: Ptr(0.5), Close: Ptr(1.5), Volume: Ptr(10.0)}
	}

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.InsertMany(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.InsertMany(ctx, "candles", []any{newCandle("A"), newCandle("B")}))
	exec := fc.lastExec()
	assert.Contains(t, exec.sql, "INSERT INTO candles (timestamp, symbol, open, high, low, close, volume)")
	assert.Contains(t, exec.sql, "VALUES (?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?)")
	require.Len(t, exec.args, 14)
	assert.Equal(t, "A", exec.args[1])
	assert.Equal(t, "B", exec.args[8])

	// 空数据 → ErrInvalidColumnData
	fc2 := newFakeConn()
	if err := newFakeClient(fc2).InsertMany(ctx, "candles", []any{}); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// 列不一致 → ErrInvalidColumnData
	fc3 := newFakeConn()
	if err := newFakeClient(fc3).InsertMany(ctx, "t", []any{
		&Candle{Symbol: Ptr("A")},
		&struct {
			Other string `ch:"other"`
		}{Other: "x"},
	}); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// prepare 失败（非指针元素）→ ErrPrepareInsertDataFailed
	fc4 := newFakeConn()
	if err := newFakeClient(fc4).InsertMany(ctx, "candles", []any{*newCandle("A")}); !errors.Is(err, ErrPrepareInsertDataFailed) {
		t.Fatalf("want ErrPrepareInsertDataFailed, got %v", err)
	}

	// Exec 失败 → ErrInsertFailed
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.execErrQueue, errors.New("insert many boom"))
	if err := newFakeClient(fc5).InsertMany(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrInsertFailed) {
		t.Fatalf("want ErrInsertFailed, got %v", err)
	}
}

func TestFakeClient_AsyncInsert(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	candle := &Candle{Symbol: Ptr("BTC"), Close: Ptr(30500.0)}
	if err := nilCli.AsyncInsert(ctx, "candles", candle, true); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.AsyncInsert(ctx, "candles", candle, true))
	asyncs := fc.asyncCalls()
	require.Len(t, asyncs, 1)
	assert.True(t, asyncs[0].wait)
	assert.Contains(t, asyncs[0].sql, "INSERT INTO candles")
	require.Len(t, asyncs[0].args, 7)
	assert.Equal(t, "BTC", asyncs[0].args[1])

	// prepare 失败
	fc2 := newFakeConn()
	if err := newFakeClient(fc2).AsyncInsert(ctx, "candles", "not-a-struct", true); !errors.Is(err, ErrPrepareInsertDataFailed) {
		t.Fatalf("want ErrPrepareInsertDataFailed, got %v", err)
	}

	// 驱动错误 → ErrAsyncInsertFailed
	fc3 := newFakeConn()
	fc3.enqueueErr(&fc3.asyncErrQueue, errors.New("async boom"))
	if err := newFakeClient(fc3).AsyncInsert(ctx, "candles", candle, false); !errors.Is(err, ErrAsyncInsertFailed) {
		t.Fatalf("want ErrAsyncInsertFailed, got %v", err)
	}
}

func TestFakeClient_AsyncInsertMany(t *testing.T) {
	ctx := context.Background()

	newCandle := func(sym string) *Candle {
		return &Candle{Symbol: Ptr(sym), Open: Ptr(1.0), Close: Ptr(2.0)}
	}

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.AsyncInsertMany(ctx, "candles", []any{newCandle("A")}, true); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功（Candle 有 7 个 tagged 字段，占位符与参数按行展开）
	fc := newFakeConn()
	require.NoError(t, newFakeClient(fc).AsyncInsertMany(ctx, "candles", []any{newCandle("A"), newCandle("B")}, false))
	asyncs := fc.asyncCalls()
	require.Len(t, asyncs, 1)
	assert.False(t, asyncs[0].wait)
	assert.Contains(t, asyncs[0].sql, "VALUES (?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?)")
	require.Len(t, asyncs[0].args, 14)
	assert.Equal(t, "A", asyncs[0].args[1])
	assert.Equal(t, "B", asyncs[0].args[8])

	// 空数据 → ErrInvalidColumnData
	fc2 := newFakeConn()
	if err := newFakeClient(fc2).AsyncInsertMany(ctx, "candles", []any{}, true); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// 列不一致 → ErrInvalidColumnData
	fc3 := newFakeConn()
	if err := newFakeClient(fc3).AsyncInsertMany(ctx, "t", []any{
		&Candle{Symbol: Ptr("A")},
		&struct {
			Other string `ch:"other"`
		}{Other: "x"},
	}, true); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// prepare 失败 → ErrPrepareInsertDataFailed
	fc4 := newFakeConn()
	if err := newFakeClient(fc4).AsyncInsertMany(ctx, "candles", []any{"not-a-pointer"}, true); !errors.Is(err, ErrPrepareInsertDataFailed) {
		t.Fatalf("want ErrPrepareInsertDataFailed, got %v", err)
	}

	// 驱动错误 → ErrAsyncInsertFailed
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.asyncErrQueue, errors.New("async many boom"))
	if err := newFakeClient(fc5).AsyncInsertMany(ctx, "candles", []any{newCandle("A")}, true); !errors.Is(err, ErrAsyncInsertFailed) {
		t.Fatalf("want ErrAsyncInsertFailed, got %v", err)
	}
}

func TestFakeClient_BatchInsert(t *testing.T) {
	ctx := context.Background()

	newCandle := func(sym string) *Candle {
		return &Candle{Symbol: Ptr(sym), Open: Ptr(1.0), Close: Ptr(2.0)}
	}

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.BatchInsert(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功：PrepareBatch + 逐行 Append + Send
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.BatchInsert(ctx, "candles", []any{newCandle("A"), newCandle("B")}))
	require.Len(t, fc.batchPrepares, 1)
	assert.Contains(t, fc.batchPrepares[0], "INSERT INTO candles (timestamp, symbol, open, high, low, close, volume) VALUES")
	require.Len(t, fc.batches, 1)
	batch := fc.batches[0]
	appends := batch.appendCalls()
	require.Len(t, appends, 2)
	require.Len(t, appends[0], 7)
	assert.Equal(t, "A", appends[0][1])
	assert.Equal(t, "B", appends[1][1])
	assert.Equal(t, 1, batch.sendCalls())

	// 空数据 → ErrInvalidColumnData
	fc2 := newFakeConn()
	if err := newFakeClient(fc2).BatchInsert(ctx, "candles", []any{}); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// 列不一致 → ErrInvalidColumnData
	fc3 := newFakeConn()
	if err := newFakeClient(fc3).BatchInsert(ctx, "t", []any{
		&Candle{Symbol: Ptr("A")},
		&struct {
			Other string `ch:"other"`
		}{Other: "x"},
	}); !errors.Is(err, ErrInvalidColumnData) {
		t.Fatalf("want ErrInvalidColumnData, got %v", err)
	}

	// prepare 失败 → ErrPrepareInsertDataFailed
	fc4 := newFakeConn()
	if err := newFakeClient(fc4).BatchInsert(ctx, "candles", []any{"not-a-pointer"}); !errors.Is(err, ErrPrepareInsertDataFailed) {
		t.Fatalf("want ErrPrepareInsertDataFailed, got %v", err)
	}

	// 注意（产品代码行为）：BatchInsert 将 batchExec 的细粒度错误
	// （ErrBatchPrepareFailed / ErrBatchAppendFailed / ErrBatchSendFailed）
	// 统一吞掉并替换为 ErrBatchInsertFailed。

	// batchExec: PrepareBatch 失败 → ErrBatchInsertFailed
	fc5 := newFakeConn()
	fc5.enqueueErr(&fc5.batchErrQueue, errors.New("prepare boom"))
	if err := newFakeClient(fc5).BatchInsert(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrBatchInsertFailed) {
		t.Fatalf("want ErrBatchInsertFailed, got %v", err)
	}

	// batchExec: Append 失败 → ErrBatchInsertFailed
	fc6 := newFakeConn()
	fc6.enqueueBatches(newFakeBatch().withAppendErr(errors.New("append boom"), false))
	if err := newFakeClient(fc6).BatchInsert(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrBatchInsertFailed) {
		t.Fatalf("want ErrBatchInsertFailed, got %v", err)
	}

	// batchExec: Send 失败 → ErrBatchInsertFailed
	fc7 := newFakeConn()
	fc7.enqueueBatches(newFakeBatch().withSendErr(errors.New("send boom")))
	if err := newFakeClient(fc7).BatchInsert(ctx, "candles", []any{newCandle("A")}); !errors.Is(err, ErrBatchInsertFailed) {
		t.Fatalf("want ErrBatchInsertFailed, got %v", err)
	}

	// BatchInsert 整体失败 → ErrBatchInsertFailed（viewer 强制失败路径）
	fc8 := newFakeConn()
	tenantErr := viewer.EnforceOnScopedInstanceAny(context.Background(), &scopedEntity{Name: "x"})
	// scopedEntity 缺 ViewerContext 应当 fail-closed
	require.Error(t, tenantErr)
	// BatchInsert 对 tenant 实体做同样的强制（缺身份时报错）
	err := newFakeClient(fc8).BatchInsert(ctx, "t", []any{&scopedEntity{Name: "x"}})
	assert.Error(t, err)
}

func TestFakeClient_batchExec(t *testing.T) {
	ctx := context.Background()
	fc := newFakeConn()
	cli := newFakeClient(fc)

	// 成功路径
	data := [][]any{
		{"2023-10-01 12:00:00", "AAPL"},
		{"2023-10-01 12:01:00", "GOOG"},
	}
	require.NoError(t, cli.batchExec(ctx, "INSERT INTO candles (ts, symbol) VALUES (?, ?)", data))
	require.Len(t, fc.batches, 1)
	appends := fc.batches[0].appendCalls()
	require.Len(t, appends, 2)
	assert.Equal(t, "AAPL", appends[0][1])

	// PrepareBatch 失败 → ErrBatchPrepareFailed（batchExec 直调返回细粒度错误）
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.batchErrQueue, errors.New("prepare boom"))
	if err := newFakeClient(fc2).batchExec(ctx, "INSERT INTO t VALUES (?)", [][]any{{1}}); !errors.Is(err, ErrBatchPrepareFailed) {
		t.Fatalf("want ErrBatchPrepareFailed, got %v", err)
	}

	// Append 失败 → ErrBatchAppendFailed
	fc3 := newFakeConn()
	fc3.enqueueBatches(newFakeBatch().withAppendErr(errors.New("append boom"), false))
	if err := newFakeClient(fc3).batchExec(ctx, "INSERT INTO t VALUES (?)", [][]any{{1}}); !errors.Is(err, ErrBatchAppendFailed) {
		t.Fatalf("want ErrBatchAppendFailed, got %v", err)
	}

	// Send 失败 → ErrBatchSendFailed
	fc4 := newFakeConn()
	fc4.enqueueBatches(newFakeBatch().withSendErr(errors.New("send boom")))
	if err := newFakeClient(fc4).batchExec(ctx, "INSERT INTO t VALUES (?)", [][]any{{1}}); !errors.Is(err, ErrBatchSendFailed) {
		t.Fatalf("want ErrBatchSendFailed, got %v", err)
	}
}

func TestFakeClient_BatchStructs(t *testing.T) {
	ctx := context.Background()

	// conn 为 nil
	nilCli := &Client{}
	if err := nilCli.BatchStructs(ctx, "INSERT INTO candles", []any{&Candle{}}); !errors.Is(err, ErrClientNotInitialized) {
		t.Fatalf("want ErrClientNotInitialized, got %v", err)
	}

	// 成功
	fc := newFakeConn()
	cli := newFakeClient(fc)
	require.NoError(t, cli.BatchStructs(ctx, "INSERT INTO candles (symbol, open, close) VALUES (?, ?, ?)", []any{
		&Candle{Symbol: Ptr("A"), Open: Ptr(1.0), Close: Ptr(2.0)},
		&Candle{Symbol: Ptr("B"), Open: Ptr(3.0), Close: Ptr(4.0)},
	}))
	require.Len(t, fc.batches, 1)
	structs := fc.batches[0].structCalls()
	require.Len(t, structs, 2)
	assert.Equal(t, 1, fc.batches[0].sendCalls())

	// PrepareBatch 失败 → ErrBatchPrepareFailed
	fc2 := newFakeConn()
	fc2.enqueueErr(&fc2.batchErrQueue, errors.New("prepare boom"))
	if err := newFakeClient(fc2).BatchStructs(ctx, "INSERT INTO candles", []any{&Candle{}}); !errors.Is(err, ErrBatchPrepareFailed) {
		t.Fatalf("want ErrBatchPrepareFailed, got %v", err)
	}

	// AppendStruct 失败 → ErrBatchAppendFailed
	fc3 := newFakeConn()
	fc3.enqueueBatches(newFakeBatch().withAppendErr(errors.New("append boom"), false))
	if err := newFakeClient(fc3).BatchStructs(ctx, "INSERT INTO candles", []any{&Candle{}}); !errors.Is(err, ErrBatchAppendFailed) {
		t.Fatalf("want ErrBatchAppendFailed, got %v", err)
	}

	// Send 失败 → ErrBatchSendFailed
	fc4 := newFakeConn()
	fc4.enqueueBatches(newFakeBatch().withSendErr(errors.New("send boom")))
	if err := newFakeClient(fc4).BatchStructs(ctx, "INSERT INTO candles", []any{&Candle{}}); !errors.Is(err, ErrBatchSendFailed) {
		t.Fatalf("want ErrBatchSendFailed, got %v", err)
	}
}

func TestFakeClient_prepareInsertData(t *testing.T) {
	cli := newFakeClient(newFakeConn())

	// 非指针
	_, _, _, err := cli.prepareInsertData(Candle{Symbol: Ptr("x")})
	assert.Error(t, err)

	// nil 指针
	var nilCandle *Candle
	_, _, _, err = cli.prepareInsertData(nilCandle)
	assert.Error(t, err)

	// 无 tagged 字段
	_, _, _, err = cli.prepareInsertData(&struct{ Plain int }{Plain: 1})
	assert.Error(t, err)

	// 跳过 "-" 标签，ch 优先于 json
	cols, ph, vals, err := cli.prepareInsertData(&struct {
		Kept   string  `ch:"kept_col"`
		Skip   string  `ch:"-"`
		JSONed float64 `json:"json_col,omitempty"`
		Plain  int
	}{Kept: "a", Skip: "b", JSONed: 1.5, Plain: 2})
	require.NoError(t, err)
	assert.Equal(t, "kept_col, json_col", cols)
	assert.Equal(t, "?, ?", ph)
	require.Len(t, vals, 2)
	assert.Equal(t, "a", vals[0])
	assert.Equal(t, 1.5, vals[1])
}

// ---------------------------------------------------------------------------
// NewClient / options.go
// ---------------------------------------------------------------------------

func TestNewClient_WithOptions(t *testing.T) {
	// 成功构造：懒连接，不触网；options 正确落地
	cli, err := NewClient(
		WithAddresses("127.0.0.1:9000"),
		WithDatabase("db1"),
		WithUsername("u1"),
		WithPassword("p1"),
		WithDebug(false),
		WithDialTimeout(3*time.Second),
		WithReadTimeout(30*time.Second),
		WithConnMaxLifetime(time.Minute),
		WithMaxIdleConns(5),
		WithMaxOpenConns(10),
		WithBlockBufferSize(2),
		WithMaxCompressionBuffer(1<<20),
		WithCompressionMethod("zstd"),
		WithCompressionLevel(3),
		WithScheme("http"),
		WithConnectionOpenStrategy("round_robin"),
		WithHttpProxy("http://proxy.local:8080"),
		WithLogger(nil),
	)
	require.NoError(t, err)
	require.NotNil(t, cli)
	require.NotNil(t, cli.conn)
	require.NotNil(t, cli.options)

	assert.Equal(t, []string{"127.0.0.1:9000"}, cli.options.Addr)
	assert.Equal(t, "db1", cli.options.Auth.Database)
	assert.Equal(t, "u1", cli.options.Auth.Username)
	assert.Equal(t, "p1", cli.options.Auth.Password)
	assert.False(t, cli.options.Debug)
	assert.Equal(t, 3*time.Second, cli.options.DialTimeout)
	assert.Equal(t, 30*time.Second, cli.options.ReadTimeout)
	assert.Equal(t, time.Minute, cli.options.ConnMaxLifetime)
	assert.Equal(t, 5, cli.options.MaxIdleConns)
	assert.Equal(t, 10, cli.options.MaxOpenConns)
	assert.Equal(t, uint8(2), cli.options.BlockBufferSize)
	assert.Equal(t, 1<<20, cli.options.MaxCompressionBuffer)
	require.NotNil(t, cli.options.Compression)
	assert.Equal(t, clickhouseV2.CompressionZSTD, cli.options.Compression.Method)
	assert.Equal(t, 3, cli.options.Compression.Level)
	assert.Equal(t, clickhouseV2.HTTP, cli.options.Protocol)
	assert.Equal(t, clickhouseV2.ConnOpenRoundRobin, cli.options.ConnOpenStrategy)
	require.NotNil(t, cli.options.HTTPProxyURL)
	assert.Equal(t, "proxy.local:8080", cli.options.HTTPProxyURL.Host)

	// 非法 DSN：选项保持不变（ParseDSN 失败直接返回）
	before := cli.options
	WithDsn("://bad dsn")(cli)
	assert.Same(t, before, cli.options)

	// WithOptions(nil)：保持不变
	WithOptions(nil)(cli)
	assert.Same(t, before, cli.options)

	// WithOptions 非空：替换
	newOpts := &clickhouseV2.Options{Auth: clickhouseV2.Auth{Database: "other"}}
	WithOptions(newOpts)(cli)
	assert.Same(t, newOpts, cli.options)

	// 合法 DSN：替换为解析后的 options
	dsnCli := &Client{options: &clickhouseV2.Options{}}
	WithDsn("clickhouse://u:p@127.0.0.1:9000/dsnDb?dial_timeout=2s")(dsnCli)
	require.NotNil(t, dsnCli.options)
	assert.Equal(t, "dsnDb", dsnCli.options.Auth.Database)
	assert.Equal(t, "u", dsnCli.options.Auth.Username)
	assert.Equal(t, 2*time.Second, dsnCli.options.DialTimeout)
}

func TestNewClient_SchemeAndStrategyDefaults(t *testing.T) {
	c := &Client{options: &clickhouseV2.Options{}}

	WithScheme("http")(c)
	assert.Equal(t, clickhouseV2.HTTP, c.options.Protocol)

	WithScheme("https")(c)
	assert.Equal(t, clickhouseV2.HTTP, c.options.Protocol)

	WithScheme("native")(c)
	assert.Equal(t, clickhouseV2.Native, c.options.Protocol)

	WithConnectionOpenStrategy("in_order")(c)
	assert.Equal(t, clickhouseV2.ConnOpenInOrder, c.options.ConnOpenStrategy)

	WithConnectionOpenStrategy("random")(c)
	assert.Equal(t, clickhouseV2.ConnOpenRandom, c.options.ConnOpenStrategy)

	WithConnectionOpenStrategy("unknown")(c)
	assert.Equal(t, clickhouseV2.ConnOpenInOrder, c.options.ConnOpenStrategy)
}

func TestNewClient_CompressionAndProxy(t *testing.T) {
	c := &Client{options: &clickhouseV2.Options{}}

	// Compression 为 nil 时自动创建
	WithCompressionMethod("")(c)
	require.NotNil(t, c.options.Compression)
	assert.Equal(t, clickhouseV2.CompressionNone, c.options.Compression.Method)

	WithCompressionMethod("lz4")(c)
	assert.Equal(t, clickhouseV2.CompressionLZ4, c.options.Compression.Method)

	WithCompressionLevel(6)(c)
	assert.Equal(t, 6, c.options.Compression.Level)

	// 非法代理 URL：保持不变
	WithHttpProxy("://bad proxy")(c)
	assert.Nil(t, c.options.HTTPProxyURL)

	WithTLSConfig(nil)(c)
	assert.Nil(t, c.options.TLS)
}

func TestNewClient_ConnectionFailed(t *testing.T) {
	// Open 校验失败（cluster secret 缺 username）→ ErrConnectionFailed
	badOpts := &clickhouseV2.Options{
		Cluster: clickhouseV2.ClusterCredentials{Secret: "s"},
	}
	cli, err := NewClient(WithOptions(badOpts))
	if err == nil {
		t.Fatalf("expected ErrConnectionFailed, got nil")
	}
	if !errors.Is(err, ErrConnectionFailed) {
		t.Fatalf("want ErrConnectionFailed, got %v", err)
	}
	assert.Nil(t, cli)
}

// 保证 driverV2 与 sql 包在测试中被引用（部分场景需要显式类型）
var (
	_ driverV2.Row   = (*fakeRow)(nil)
	_ driverV2.Rows  = (*fakeRows)(nil)
	_ driverV2.Batch = (*fakeBatch)(nil)
	_ driverV2.Conn  = (*fakeConn)(nil)
	_                = sql.ErrNoRows
)
