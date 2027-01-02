package clickhouse

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sync"

	clickhouseV2 "github.com/ClickHouse/clickhouse-go/v2"
	column "github.com/ClickHouse/clickhouse-go/v2/lib/column"
	driverV2 "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	proto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// ---------------------------------------------------------------------------
// fakeConn：进程内脚本化 fake，实现 clickhouse-go v2 的 driver.Conn 接口。
//
// 技巧：匿名嵌入 clickhouseV2.Conn 接口（零值），未覆写的方法一旦被调用即
// panic（fail loud），保证测试对产品代码的真实调用路径保持敏感。
// 仅覆写 client.go / batch.go / repository.go 实际用到的方法：
//   Query / QueryRow / Select / Exec / AsyncInsert / PrepareBatch / Ping /
//   Close / ServerVersion。
//
// 返回值按「脚本队列」出队：
//   - 队列为空时该调用走默认成功路径；
//   - 队列中显式入队 nil 表示该次调用成功（用于编排「第 N 次失败」序列）；
//   - 每次调用同时记录收到的 SQL 与参数，供测试断言。
// ---------------------------------------------------------------------------

// fakeQueryCall 记录一次 Query / Select 调用的 SQL 与参数。
type fakeQueryCall struct {
	sql  string
	args []any
}

// fakeExecCall 记录一次 Exec 调用的 SQL 与参数。
type fakeExecCall struct {
	sql  string
	args []any
}

// fakeAsyncCall 记录一次 AsyncInsert 调用。
type fakeAsyncCall struct {
	sql  string
	wait bool
	args []any
}

type fakeConn struct {
	clickhouseV2.Conn // 嵌入接口（零值）：未覆写的方法调用即 panic

	mu sync.Mutex

	// 脚本化返回值（按调用顺序出队；队列为空走默认成功；显式 nil 表示该次成功）
	queryErrQueue    []error
	queryQueue       []driverV2.Rows
	queryRowQueue    []driverV2.Row
	selectErrQueue   []error
	execErrQueue     []error
	asyncErrQueue    []error
	batchErrQueue    []error // PrepareBatch 返回的错误序列
	batchQueue       []*fakeBatch
	pingErrQueue     []error
	closeErrQueue    []error
	serverVersion    *driverV2.ServerVersion
	serverVersionErr error

	// 调用记录
	queries       []fakeQueryCall
	rows          []driverV2.Rows // 每次 Query 返回的 rows（供测试复查）
	queryRows     []fakeQueryCall
	selects       []fakeQueryCall
	execs         []fakeExecCall
	asyncs        []fakeAsyncCall
	pings         int
	closes        int
	batchPrepares []string
	batches       []*fakeBatch
}

func newFakeConn() *fakeConn { return &fakeConn{} }

// popError 从错误队列出队一个错误；队列空则返回 nil（默认成功）。
func (f *fakeConn) popError(q *[]error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(*q) == 0 {
		return nil
	}
	err := (*q)[0]
	*q = (*q)[1:]
	return err
}

func (f *fakeConn) enqueueErr(q *[]error, errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*q = append(*q, errs...)
}

func (f *fakeConn) enqueueRows(rows ...driverV2.Rows) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queryQueue = append(f.queryQueue, rows...)
}

func (f *fakeConn) enqueueQueryRows(rows ...driverV2.Row) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queryRowQueue = append(f.queryRowQueue, rows...)
}

func (f *fakeConn) enqueueBatches(batches ...*fakeBatch) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batchQueue = append(f.batchQueue, batches...)
}

func (f *fakeConn) Query(ctx context.Context, query string, args ...any) (driverV2.Rows, error) {
	f.mu.Lock()
	f.queries = append(f.queries, fakeQueryCall{sql: query, args: args})
	var rows driverV2.Rows
	if len(f.queryQueue) > 0 {
		rows = f.queryQueue[0]
		f.queryQueue = f.queryQueue[1:]
	}
	f.rows = append(f.rows, rows)
	f.mu.Unlock()

	if err := f.popError(&f.queryErrQueue); err != nil {
		return nil, err
	}
	if rows == nil {
		rows = newFakeRows() // 默认空结果集
	}
	return rows, nil
}

func (f *fakeConn) QueryRow(ctx context.Context, query string, args ...any) driverV2.Row {
	f.mu.Lock()
	f.queryRows = append(f.queryRows, fakeQueryCall{sql: query, args: args})
	var row driverV2.Row
	hadScripted := len(f.queryRowQueue) > 0
	if hadScripted {
		row = f.queryRowQueue[0]
		f.queryRowQueue = f.queryRowQueue[1:]
	}
	f.mu.Unlock()

	if !hadScripted {
		// 无脚本时模拟「无行」行为（与真实驱动一致：错误延迟到 Scan 才暴露）
		row = &fakeRow{scanErr: sql.ErrNoRows}
	}
	return row
}

func (f *fakeConn) Select(ctx context.Context, dest any, query string, args ...any) error {
	f.mu.Lock()
	f.selects = append(f.selects, fakeQueryCall{sql: query, args: args})
	f.mu.Unlock()
	return f.popError(&f.selectErrQueue)
}

func (f *fakeConn) Exec(ctx context.Context, query string, args ...any) error {
	f.mu.Lock()
	f.execs = append(f.execs, fakeExecCall{sql: query, args: args})
	f.mu.Unlock()
	return f.popError(&f.execErrQueue)
}

func (f *fakeConn) AsyncInsert(ctx context.Context, query string, wait bool, args ...any) error {
	f.mu.Lock()
	f.asyncs = append(f.asyncs, fakeAsyncCall{sql: query, wait: wait, args: args})
	f.mu.Unlock()
	return f.popError(&f.asyncErrQueue)
}

func (f *fakeConn) PrepareBatch(ctx context.Context, query string, opts ...driverV2.PrepareBatchOption) (driverV2.Batch, error) {
	f.mu.Lock()
	f.batchPrepares = append(f.batchPrepares, query)
	var batch *fakeBatch
	if len(f.batchQueue) > 0 {
		batch = f.batchQueue[0]
		f.batchQueue = f.batchQueue[1:]
	} else {
		batch = newFakeBatch()
	}
	f.batches = append(f.batches, batch)
	f.mu.Unlock()

	if err := f.popError(&f.batchErrQueue); err != nil {
		return nil, err
	}
	return batch, nil
}

func (f *fakeConn) Ping(ctx context.Context) error {
	f.mu.Lock()
	f.pings++
	f.mu.Unlock()
	return f.popError(&f.pingErrQueue)
}

func (f *fakeConn) Close() error {
	f.mu.Lock()
	f.closes++
	f.mu.Unlock()
	return f.popError(&f.closeErrQueue)
}

func (f *fakeConn) ServerVersion() (*driverV2.ServerVersion, error) {
	if f.serverVersionErr != nil {
		return nil, f.serverVersionErr
	}
	if f.serverVersion != nil {
		return f.serverVersion, nil
	}
	return &driverV2.ServerVersion{
		Name:        "ClickHouse",
		DisplayName: "fake",
		Revision:    54466,
		Version:     proto.Version{Major: 24, Minor: 3, Patch: 1},
	}, nil
}

// --- 访问器（测试断言用） ---------------------------------------------------

func (f *fakeConn) queryCalls() []fakeQueryCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeQueryCall, len(f.queries))
	copy(out, f.queries)
	return out
}

func (f *fakeConn) execCalls() []fakeExecCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeExecCall, len(f.execs))
	copy(out, f.execs)
	return out
}

func (f *fakeConn) asyncCalls() []fakeAsyncCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeAsyncCall, len(f.asyncs))
	copy(out, f.asyncs)
	return out
}

func (f *fakeConn) selectCalls() []fakeQueryCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeQueryCall, len(f.selects))
	copy(out, f.selects)
	return out
}

func (f *fakeConn) lastExec() fakeExecCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.execs) == 0 {
		return fakeExecCall{}
	}
	return f.execs[len(f.execs)-1]
}

func (f *fakeConn) closeCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closes
}

// returnedRows 返回每次 Query 返回的 rows（供测试复查 Close 等行为）。
func (f *fakeConn) returnedRows() []driverV2.Rows {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]driverV2.Rows, len(f.rows))
	copy(out, f.rows)
	return out
}

func (f *fakeConn) pingCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pings
}

// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// fakeRow：实现 driver.Row（QueryRow 返回值）。
// ---------------------------------------------------------------------------

type fakeRow struct {
	driverV2.Row // 嵌入接口：未覆写的方法调用即 panic

	val     any   // Scan 用的标量值（如 uint8(1)）
	struct_ any   // ScanStruct 用的结构体指针
	scanErr error // 非 nil 时 Scan/ScanStruct 直接返回该错误
}

func (r *fakeRow) Err() error { return nil }

func (r *fakeRow) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	if len(dest) == 0 {
		return errors.New("fakeRow: no destination")
	}
	return assignScalar(r.val, dest[0])
}

func (r *fakeRow) ScanStruct(dest any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	if r.struct_ == nil {
		return errors.New("fakeRow: no scripted struct")
	}
	return jsonCopyTo(r.struct_, dest)
}

// ---------------------------------------------------------------------------
// fakeRows：实现 driver.Rows（Query 返回值）。
//
// 每行数据可以是：
//   - 结构体指针（供 ScanStruct，经 JSON 深拷贝填充）；
//   - []any 标量序列（供 Scan，按位置反射赋值，如 COUNT 查询的 uint64）。
// ---------------------------------------------------------------------------

type fakeRows struct {
	driverV2.Rows // 嵌入接口：未覆写的方法调用即 panic

	mu       sync.Mutex
	columns  []string
	rows     []any // 每行：结构体指针 或 []any
	idx      int   // 下一条待返回的行号（从 1 开始，0 表示尚未 Next）
	iterErr  error // Err() 返回的迭代错误
	scanErr  error // Scan/ScanStruct 直接返回的错误（优先于行数据）
	closeErr error
	closed   bool
}

func newFakeRows(rowData ...any) *fakeRows {
	return &fakeRows{rows: rowData}
}

func (r *fakeRows) Next() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.idx++
	return r.idx <= len(r.rows)
}

func (r *fakeRows) Scan(dest ...any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.scanErr != nil {
		return r.scanErr
	}
	if r.idx == 0 || r.idx > len(r.rows) {
		return errors.New("fakeRows: Next not called or exhausted")
	}
	row, ok := r.rows[r.idx-1].([]any)
	if !ok {
		return errors.New("fakeRows: current row is not a scalar slice")
	}
	if len(dest) != len(row) {
		return errors.New("fakeRows: destination count mismatch")
	}
	for i := range dest {
		if err := assignScalar(row[i], dest[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *fakeRows) ScanStruct(dest any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.scanErr != nil {
		return r.scanErr
	}
	if r.idx == 0 || r.idx > len(r.rows) {
		return errors.New("fakeRows: Next not called or exhausted")
	}
	src := r.rows[r.idx-1]
	rv := reflect.ValueOf(src)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return errors.New("fakeRows: current row is not a struct pointer")
	}
	return jsonCopyTo(src, dest)
}

func (r *fakeRows) Columns() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.columns
}

func (r *fakeRows) ColumnTypes() []driverV2.ColumnType { return nil }

func (r *fakeRows) Totals(dest ...any) error { return nil }

func (r *fakeRows) HasData() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.rows) > 0
}

func (r *fakeRows) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.iterErr
}

func (r *fakeRows) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.closeErr
}

func (r *fakeRows) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// withColumns 设置列名（client.Select 等场景可能读取）。
func (r *fakeRows) withColumns(cols ...string) *fakeRows {
	r.columns = cols
	return r
}

// withIterErr 设置 Err() 返回的迭代错误。
func (r *fakeRows) withIterErr(err error) *fakeRows {
	r.iterErr = err
	return r
}

// withScanErr 设置 Scan/ScanStruct 直接返回的错误。
func (r *fakeRows) withScanErr(err error) *fakeRows {
	r.scanErr = err
	return r
}

// ---------------------------------------------------------------------------
// fakeBatch：实现 driver.Batch（PrepareBatch 返回值）。
// ---------------------------------------------------------------------------

type fakeBatch struct {
	driverV2.Batch // 嵌入接口：未覆写的方法调用即 panic

	mu           sync.Mutex
	appends      [][]any // 每次 Append 收到的参数序列
	structs      []any   // 每次 AppendStruct 收到的对象
	appendErr    error
	appendErrAll bool // true 时每次 Append 都返回 appendErr；false 仅首次
	appendCalled int
	sendErr      error
	sent         bool
	flushErr     error
	abortErr     error
	flushed      int
	sends        int
}

func newFakeBatch() *fakeBatch { return &fakeBatch{} }

func (b *fakeBatch) Append(v ...any) error {
	b.mu.Lock()
	b.appends = append(b.appends, v)
	b.appendCalled++
	err := b.appendErr
	if err != nil && !b.appendErrAll {
		b.appendErr = nil // 仅首次返回错误
	}
	b.mu.Unlock()
	return err
}

func (b *fakeBatch) AppendStruct(v any) error {
	b.mu.Lock()
	b.structs = append(b.structs, v)
	err := b.appendErr
	if err != nil && !b.appendErrAll {
		b.appendErr = nil
	}
	b.mu.Unlock()
	return err
}

func (b *fakeBatch) Send() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sends++
	if b.sendErr != nil {
		return b.sendErr
	}
	b.sent = true
	return nil
}

func (b *fakeBatch) IsSent() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sent
}

func (b *fakeBatch) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushed++
	return b.flushErr
}

func (b *fakeBatch) Abort() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.abortErr
}

func (b *fakeBatch) Rows() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.appends) + len(b.structs)
}

func (b *fakeBatch) Columns() []column.Interface { return nil }

func (b *fakeBatch) Column(int) driverV2.BatchColumn { return nil }

func (b *fakeBatch) Close() error { return nil }

func (b *fakeBatch) appendCalls() [][]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([][]any, len(b.appends))
	copy(out, b.appends)
	return out
}

func (b *fakeBatch) structCalls() []any {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]any, len(b.structs))
	copy(out, b.structs)
	return out
}

func (b *fakeBatch) sendCalls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sends
}

func (b *fakeBatch) withAppendErr(err error, all bool) *fakeBatch {
	b.appendErr = err
	b.appendErrAll = all
	return b
}

func (b *fakeBatch) withSendErr(err error) *fakeBatch {
	b.sendErr = err
	return b
}

// ---------------------------------------------------------------------------
// 辅助函数
// ---------------------------------------------------------------------------

// assignScalar 把标量值反射赋值到目标指针（可赋值或可转换时）。
func assignScalar(val any, dest any) error {
	dv := reflect.ValueOf(dest)
	if dv.Kind() != reflect.Ptr || dv.IsNil() {
		return errors.New("assignScalar: dest must be a non-nil pointer")
	}
	if val == nil {
		return nil
	}
	sv := reflect.ValueOf(val)
	target := dv.Elem()
	switch {
	case sv.Type().AssignableTo(target.Type()):
		target.Set(sv)
	case sv.Type().ConvertibleTo(target.Type()):
		target.Set(sv.Convert(target.Type()))
	default:
		return errors.New("assignScalar: value type mismatch")
	}
	return nil
}

// jsonCopyTo 经 JSON 序列化把 src 深拷贝进 dest（dest 必须是指针）。
func jsonCopyTo(src any, dest any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dest)
}

// newFakeClient 构造绑定 fakeConn 的 Client（绕开真实网络）。
func newFakeClient(fc *fakeConn) *Client {
	return &Client{
		conn:    fc,
		options: &clickhouseV2.Options{},
	}
}
