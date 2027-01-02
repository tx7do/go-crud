package clickhouse

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// batch.go（BatchInserter / appendStructToBatch）离线测试：通过脚本化 fakeConn
// 驱动 PrepareBatch / Append / Send 的成功与错误路径。
// ---------------------------------------------------------------------------

func TestBatchInserter_New(t *testing.T) {
	fc := newFakeConn()

	// 缺列名 → 报错
	_, err := NewBatchInserter(context.Background(), fc, "candles", 10, nil)
	assert.ErrorContains(t, err, "必须指定列名")

	_, err = NewBatchInserter(context.Background(), fc, "candles", 10, []string{})
	assert.ErrorContains(t, err, "必须指定列名")

	// batchSize <= 0 → 默认 1000
	bi, err := NewBatchInserter(context.Background(), fc, "candles", 0, []string{"timestamp", "symbol"})
	require.NoError(t, err)
	require.NotNil(t, bi)
	assert.Equal(t, 1000, bi.batchSize)

	// INSERT 语句按列名与占位符构建
	assert.Equal(t, "INSERT INTO candles (timestamp, symbol) VALUES (?, ?)", bi.insertStmt)
	assert.Equal(t, "candles", bi.tableName)
	assert.Len(t, bi.columns, 2)

	// 正常 batchSize
	bi2, err := NewBatchInserter(context.Background(), fc, "candles", 2, []string{"timestamp", "symbol"})
	require.NoError(t, err)
	assert.Equal(t, 2, bi2.batchSize)
}

func TestBatchInserter_AddAndFlush(t *testing.T) {
	ctx := context.Background()
	fc := newFakeConn()

	bi, err := NewBatchInserter(ctx, fc, "candles", 10, []string{"timestamp", "symbol"})
	require.NoError(t, err)

	// 未达批量阈值前不应触发 PrepareBatch
	ts := "2023-10-01 12:00:00"
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("A")}))
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("B")}))
	assert.Empty(t, fc.batchPrepares)

	// Flush 强制提交
	require.NoError(t, bi.Flush())
	require.Len(t, fc.batchPrepares, 1)
	assert.Contains(t, fc.batchPrepares[0], "INSERT INTO candles (timestamp, symbol) VALUES (?, ?)")
	require.Len(t, fc.batches, 1)
	assert.Equal(t, 2, fc.batches[0].Rows())
	assert.Equal(t, 1, fc.batches[0].sendCalls())

	// 空批次 Flush 不触发 PrepareBatch
	require.NoError(t, bi.Flush())
	assert.Len(t, fc.batchPrepares, 1)

	// 已清空 rows
	assert.Empty(t, bi.rows)
	_ = ts
}

func TestBatchInserter_AutoFlushAtBatchSize(t *testing.T) {
	ctx := context.Background()
	fc := newFakeConn()

	bi, err := NewBatchInserter(ctx, fc, "candles", 2, []string{"symbol"})
	require.NoError(t, err)

	// 第 2 条达到 batchSize 时自动提交
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("A")}))
	assert.Empty(t, fc.batchPrepares)
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("B")}))
	require.Len(t, fc.batchPrepares, 1)
	require.Len(t, fc.batches, 1)
	require.Len(t, fc.batches[0].appendCalls(), 2)

	// 后续行进入新批次
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("C")}))
	assert.Len(t, fc.batchPrepares, 1)
	require.NoError(t, bi.Flush())
	assert.Len(t, fc.batchPrepares, 2)
	require.Len(t, fc.batches[1].appendCalls(), 1)
}

func TestBatchInserter_CloseFlushesAndCancels(t *testing.T) {
	ctx := context.Background()
	fc := newFakeConn()

	bi, err := NewBatchInserter(ctx, fc, "candles", 10, []string{"symbol"})
	require.NoError(t, err)

	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("A")}))

	// Close 提交剩余数据
	require.NoError(t, bi.Close())
	require.Len(t, fc.batchPrepares, 1)
	assert.Equal(t, 1, fc.batches[0].Rows())

	// Close 之后 ctx 已取消：Add 返回 context.Canceled
	err = bi.Add(&Candle{Symbol: Ptr("B")})
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
	assert.Empty(t, fc.batchPrepares[1:]) // 未再触发新批次
}

func TestBatchInserter_Errors(t *testing.T) {
	ctx := context.Background()

	// PrepareBatch 失败 → ErrBatchPrepareFailed
	fc := newFakeConn()
	fc.enqueueErr(&fc.batchErrQueue, errors.New("prepare boom"))
	bi, err := NewBatchInserter(ctx, fc, "candles", 10, []string{"symbol"})
	require.NoError(t, err)
	require.NoError(t, bi.Add(&Candle{Symbol: Ptr("A")}))
	if err := bi.Flush(); !errors.Is(err, ErrBatchPrepareFailed) {
		t.Fatalf("want ErrBatchPrepareFailed, got %v", err)
	}

	// Append 失败 → ErrBatchAppendFailed
	fc2 := newFakeConn()
	fc2.enqueueBatches(newFakeBatch().withAppendErr(errors.New("append boom"), false))
	bi2, err := NewBatchInserter(ctx, fc2, "candles", 10, []string{"symbol"})
	require.NoError(t, err)
	require.NoError(t, bi2.Add(&Candle{Symbol: Ptr("A")}))
	if err := bi2.Flush(); !errors.Is(err, ErrBatchAppendFailed) {
		t.Fatalf("want ErrBatchAppendFailed, got %v", err)
	}

	// Send 失败 → ErrBatchSendFailed
	fc3 := newFakeConn()
	fc3.enqueueBatches(newFakeBatch().withSendErr(errors.New("send boom")))
	bi3, err := NewBatchInserter(ctx, fc3, "candles", 10, []string{"symbol"})
	require.NoError(t, err)
	require.NoError(t, bi3.Add(&Candle{Symbol: Ptr("A")}))
	if err := bi3.Flush(); !errors.Is(err, ErrBatchSendFailed) {
		t.Fatalf("want ErrBatchSendFailed, got %v", err)
	}

	// 父 ctx 已取消时 Add 直接返回 ctx.Err()
	fc4 := newFakeConn()
	cancelCtx, cancel := context.WithCancel(ctx)
	bi4, err := NewBatchInserter(cancelCtx, fc4, "candles", 10, []string{"symbol"})
	require.NoError(t, err)
	cancel()
	err = bi4.Add(&Candle{Symbol: Ptr("A")})
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
}

// TestAppendStructToBatch_MatchRules 覆盖列名到结构体字段的三种匹配规则
// （ch 标签 / json 标签 / 字段名）与错误分支。
func TestAppendStructToBatch_MatchRules(t *testing.T) {
	fb := newFakeBatch()

	// ch 标签匹配（Candle 的 timestamp/symbol 均有 ch 标签；指针字段原样传递）
	err := appendStructToBatch(fb, &Candle{Symbol: Ptr("AAPL"), Open: Ptr(1.5)}, []string{"symbol", "open"})
	require.NoError(t, err)
	appends := fb.appendCalls()
	require.Len(t, appends, 1)
	require.Len(t, appends[0], 2)
	require.IsType(t, Ptr(""), appends[0][0])
	assert.Equal(t, "AAPL", *(appends[0][0].(*string)))
	require.IsType(t, Ptr(1.5), appends[0][1])
	assert.Equal(t, 1.5, *(appends[0][1].(*float64)))

	// json 标签匹配
	fb2 := newFakeBatch()
	v := struct {
		Num float64 `json:"numVal"`
	}{Num: 3.14}
	require.NoError(t, appendStructToBatch(fb2, &v, []string{"numVal"}))
	require.Len(t, fb2.appendCalls(), 1)
	assert.Equal(t, 3.14, fb2.appendCalls()[0][0])

	// 字段名匹配（无任何标签）
	fb3 := newFakeBatch()
	plain := struct{ Name string }{Name: "n"}
	require.NoError(t, appendStructToBatch(fb3, plain, []string{"Name"}))
	require.Len(t, fb3.appendCalls(), 1)
	assert.Equal(t, "n", fb3.appendCalls()[0][0])

	// 值指针（非 &struct）同样可匹配
	fb4 := newFakeBatch()
	require.NoError(t, appendStructToBatch(fb4, plain, []string{"Name"}))
	require.Len(t, fb4.appendCalls(), 1)

	// 未知列 → 报错
	fb5 := newFakeBatch()
	err = appendStructToBatch(fb5, plain, []string{"missing"})
	assert.ErrorContains(t, err, "未找到列 missing")

	// nil 指针 → 报错
	var nilCandle *Candle
	fb6 := newFakeBatch()
	err = appendStructToBatch(fb6, nilCandle, []string{"symbol"})
	assert.ErrorContains(t, err, "nil指针")

	// 非结构体 → 报错
	fb7 := newFakeBatch()
	err = appendStructToBatch(fb7, 42, []string{"x"})
	assert.ErrorContains(t, err, "期望结构体类型")

	// Append 失败透传
	fb8 := newFakeBatch().withAppendErr(errors.New("append boom"), false)
	err = appendStructToBatch(fb8, plain, []string{"Name"})
	assert.EqualError(t, err, "append boom")
}
