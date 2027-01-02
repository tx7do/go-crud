package doris

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// client_mock_test.go：Client 便捷方法的全离线覆盖（sqlmock），
// 覆盖 Exec/Get/Select/Query/事务包装/会话变量等成功与错误路径。

// ---------------------------------------------------------------------------
// Close / DB
// ---------------------------------------------------------------------------

func TestClientMock_CloseAndDB(t *testing.T) {
	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	assert.NotNil(t, cli.DB(), "DB() 应返回底层 sqlx.DB")

	mock.ExpectClose()
	require.NoError(t, cli.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	// 零值 client（无 db）Close 应直接返回 nil
	var empty Client
	assert.NoError(t, empty.Close())
}

// ---------------------------------------------------------------------------
// Exec / ExecContext
// ---------------------------------------------------------------------------

func TestClientMock_ExecVariants(t *testing.T) {
	cli, mock, closeFn := newMockClient(t)
	defer closeFn()
	ctx := context.Background()

	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM t WHERE id = ?")).
		WithArgs(1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	res, err := cli.Exec("DELETE FROM t WHERE id = ?", 1)
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM t WHERE id = ?")).
		WithArgs(2).
		WillReturnResult(sqlmock.NewResult(0, 1))
	res, err = cli.ExecContext(ctx, "DELETE FROM t WHERE id = ?", 2)
	require.NoError(t, err)
	n, _ = res.RowsAffected()
	assert.Equal(t, int64(1), n)

	// 执行失败
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM t WHERE id = ?")).
		WithArgs(3).
		WillReturnError(errors.New("boom"))
	_, err = cli.Exec("DELETE FROM t WHERE id = ?", 3)
	assert.Error(t, err)

	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM t WHERE id = ?")).
		WithArgs(4).
		WillReturnError(errors.New("boom"))
	_, err = cli.ExecContext(ctx, "DELETE FROM t WHERE id = ?", 4)
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// Get / GetContext / Select / SelectContext
// ---------------------------------------------------------------------------

type clientRowEntity struct {
	ID   int    `db:"id"`
	Name string `db:"name"`
}

func TestClientMock_GetVariants(t *testing.T) {
	cli, mock, closeFn := newMockClient(t)
	defer closeFn()
	ctx := context.Background()

	rows := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"id", "name"}).AddRow(1, "foo")
	}

	// Get 成功
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t WHERE id = ?")).
		WithArgs(1).WillReturnRows(rows())
	var one clientRowEntity
	require.NoError(t, cli.Get(&one, "SELECT id, name FROM t WHERE id = ?", 1))
	assert.Equal(t, 1, one.ID)

	// GetContext 成功
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t WHERE id = ?")).
		WithArgs(1).WillReturnRows(rows())
	var oneCtx clientRowEntity
	require.NoError(t, cli.GetContext(ctx, &oneCtx, "SELECT id, name FROM t WHERE id = ?", 1))
	assert.Equal(t, "foo", oneCtx.Name)

	// Select 成功
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnRows(rows().AddRow(2, "bar"))
	var many []clientRowEntity
	require.NoError(t, cli.Select(&many, "SELECT id, name FROM t"))
	assert.Len(t, many, 2)

	// SelectContext 成功
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnRows(rows())
	var manyCtx []clientRowEntity
	require.NoError(t, cli.SelectContext(ctx, &manyCtx, "SELECT id, name FROM t"))
	assert.Len(t, manyCtx, 1)

	// 错误路径
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.Get(&one, "SELECT id, name FROM t"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.GetContext(ctx, &one, "SELECT id, name FROM t"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.Select(&many, "SELECT id, name FROM t"))

	mock.ExpectQuery(regexp.QuoteMeta("SELECT id, name FROM t")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.SelectContext(ctx, &many, "SELECT id, name FROM t"))

	// 类型不匹配导致扫描失败（Get）
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id FROM t")).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("not-an-int"))
	var bad clientRowEntity
	assert.Error(t, cli.Get(&bad, "SELECT id FROM t"))

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// Query（creator/results 形式）错误路径
// ---------------------------------------------------------------------------

func TestClientMock_QueryErrors(t *testing.T) {
	ctx := context.Background()

	// nil db
	var empty Client
	var results []any
	assert.Error(t, empty.Query(ctx, func() any { return &clientRowEntity{} }, &results, "SELECT 1"))

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// 查询失败
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id FROM t")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.Query(ctx, func() any { return &clientRowEntity{} }, &results, "SELECT id FROM t"))

	// 行扫描失败（值类型不匹配）
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id FROM t")).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("oops"))
	assert.Error(t, cli.Query(ctx, func() any { return &clientRowEntity{} }, &results, "SELECT id FROM t"))

	// 行迭代错误（rows.Err() 路径）
	mock.ExpectQuery(regexp.QuoteMeta("SELECT id FROM t")).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).
			AddRow(1).
			AddRow(2).
			RowError(1, errors.New("row boom")))
	err := cli.Query(ctx, func() any { return &clientRowEntity{} }, &results, "SELECT id FROM t")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "row boom")

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// BatchInsert / BatchInsertStruct / BatchInsertProto 校验与错误路径
// ---------------------------------------------------------------------------

func TestClientMock_BatchInsertValidation(t *testing.T) {
	cli, _, closeFn := newMockClient(t)
	defer closeFn()
	ctx := context.Background()

	// 空行集
	_, err := cli.BatchInsert(ctx, "t", []string{"id"}, nil)
	assert.Error(t, err)

	_, err = cli.BatchInsert(ctx, "t", []string{"id"}, [][]any{})
	assert.Error(t, err)

	// 表名为空 → BuildInsertSQL 失败
	_, err = cli.BatchInsert(ctx, "", []string{"id"}, [][]any{{1}})
	assert.Error(t, err)

	// 行列数不匹配
	_, err = cli.BatchInsert(ctx, "t", []string{"id", "name"}, [][]any{{1}})
	assert.Error(t, err)
	_, err = cli.BatchInsert(ctx, "t", []string{"id"}, [][]any{{1, "extra"}})
	assert.Error(t, err)

	// 正常两行插入
	mock2, mock, cleanup := newMockClient(t)
	defer cleanup()
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO "t" ("id") VALUES (?),(?)`)).
		WithArgs(1, 2).
		WillReturnResult(sqlmock.NewResult(0, 2))
	_, err = mock2.BatchInsert(ctx, "t", []string{"id"}, [][]any{{1}, {2}})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestClientMock_BatchInsertStructAndProto(t *testing.T) {
	cli, mock, closeFn := newMockClient(t)
	defer closeFn()
	ctx := context.Background()

	// BatchInsertStruct 成功（两列两行）
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO "t" ("id","name") VALUES (?,?),(?,?)`)).
		WithArgs(1, "a", 2, "b").
		WillReturnResult(sqlmock.NewResult(0, 2))
	res, err := cli.BatchInsertStruct(ctx, "t", []any{
		&clientRowEntity{ID: 1, Name: "a"},
		&clientRowEntity{ID: 2, Name: "b"},
	})
	require.NoError(t, err)
	n, _ := res.RowsAffected()
	assert.Equal(t, int64(2), n)

	// BatchInsertStruct 空切片 → ExtractColumnsAndRows 报错
	_, err = cli.BatchInsertStruct(ctx, "t", []any{})
	assert.Error(t, err)

	// BatchInsertStruct 非结构体元素
	_, err = cli.BatchInsertStruct(ctx, "t", []any{42})
	assert.Error(t, err)

	// BatchInsertProto（反射按结构体处理）成功
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO "t" ("id","name") VALUES (?,?)`)).
		WithArgs(9, "").
		WillReturnResult(sqlmock.NewResult(0, 1))
	_, err = cli.BatchInsertProto(ctx, "t", []any{&clientRowEntity{ID: 9}})
	require.NoError(t, err)

	// BatchInsertProto 错误路径
	_, err = cli.BatchInsertProto(ctx, "t", []any{})
	assert.Error(t, err)
	_, err = cli.BatchInsertProto(ctx, "t", []any{"not-a-struct"})
	assert.Error(t, err)

	// BatchInsertStruct 走 BatchInsert 内部执行失败
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO "t" ("id","name") VALUES (?,?)`)).
		WithArgs(7, "").
		WillReturnError(errors.New("boom"))
	_, err = cli.BatchInsertStruct(ctx, "t", []any{&clientRowEntity{ID: 7}})
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// SetSession / SetSQLMode / SetSessionVars 错误路径
// ---------------------------------------------------------------------------

func TestClientMock_SetSessionAndSQLMode(t *testing.T) {
	cli, mock, closeFn := newMockClient(t)
	defer closeFn()
	ctx := context.Background()

	mock.ExpectExec(regexp.QuoteMeta("SET SESSION time_zone = 'Asia/Shanghai'")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	assert.NoError(t, cli.SetSession(ctx, "SET SESSION time_zone = 'Asia/Shanghai'"))

	mock.ExpectExec(regexp.QuoteMeta("SET SESSION sql_mode = ?")).
		WithArgs("STRICT_TRANS_TABLES").
		WillReturnResult(sqlmock.NewResult(0, 0))
	assert.NoError(t, cli.SetSQLMode(ctx, "STRICT_TRANS_TABLES"))

	// 错误路径
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION x = 1")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.SetSession(ctx, "SET SESSION x = 1"))

	mock.ExpectExec(regexp.QuoteMeta("SET SESSION sql_mode = ?")).
		WithArgs("STRICT").
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.SetSQLMode(ctx, "STRICT"))

	// SetSessionVars：非法变量名 fail-fast（不产生任何执行）
	assert.Error(t, cli.SetSessionVars(ctx, map[string]string{"bad name": "1"}))

	// SetSessionVars：执行失败
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).
		WillReturnError(errors.New("boom"))
	assert.Error(t, cli.SetSessionVars(ctx, map[string]string{"a": "1"}))

	// 空变量集直接成功
	assert.NoError(t, cli.SetSessionVars(ctx, nil))

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// WithSessionConn / RunWithSession
// ---------------------------------------------------------------------------

func TestClientMock_WithSessionConn(t *testing.T) {
	ctx := context.Background()

	// nil db
	var empty Client
	err := empty.WithSessionConn(ctx, nil, func(_ context.Context, _ *sql.Conn) error { return nil })
	assert.Error(t, err)

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// 成功：空语句跳过，两条 SET 均在同一连接执行，fn 收到该连接
	var usedConn *sql.Conn
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION b = 2")).WillReturnResult(sqlmock.NewResult(0, 0))
	err = cli.WithSessionConn(ctx,
		[]string{"  ", "SET SESSION a = 1", "SET SESSION b = 2"},
		func(_ context.Context, conn *sql.Conn) error {
			usedConn = conn
			return nil
		})
	require.NoError(t, err)
	assert.NotNil(t, usedConn)

	// 语句执行失败
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnError(errors.New("boom"))
	err = cli.WithSessionConn(ctx, []string{"SET SESSION a = 1"},
		func(_ context.Context, _ *sql.Conn) error { return nil })
	assert.Error(t, err)

	// fn 返回错误原样透传
	err = cli.WithSessionConn(ctx, nil, func(_ context.Context, _ *sql.Conn) error {
		return errors.New("fn failed")
	})
	require.Error(t, err)
	assert.Equal(t, "fn failed", err.Error())

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestClientMock_RunWithSession(t *testing.T) {
	ctx := context.Background()

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// 非法变量名 fail-fast
	err := cli.RunWithSession(ctx, map[string]string{"bad name": "1"}, nil)
	assert.Error(t, err)

	// 成功：RunWithSession 不对变量排序（map 遍历序随机），关闭顺序匹配
	mock.MatchExpectationsInOrder(false)
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION batch_size = 1000")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION exec_mem_limit = 2G")).WillReturnResult(sqlmock.NewResult(0, 0))
	err = cli.RunWithSession(ctx,
		map[string]string{"exec_mem_limit": "2G", "batch_size": "1000"},
		func(_ context.Context, _ *sql.Conn) error { return nil })
	require.NoError(t, err)

	// fn 失败透传
	err = cli.RunWithSession(ctx, map[string]string{"batch_size": "1"},
		func(_ context.Context, _ *sql.Conn) error { return errors.New("fn failed") })
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// BeginTx / WithTx / RunInTx
// ---------------------------------------------------------------------------

func TestClientMock_BeginTx(t *testing.T) {
	ctx := context.Background()

	var empty Client
	_, err := empty.BeginTx(ctx, nil)
	assert.Error(t, err)

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	mock.ExpectBegin()
	tx, err := cli.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NotNil(t, tx)
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())

	// 池上开启事务失败（无 ExpectBegin）
	_, err = cli.BeginTx(ctx, nil)
	assert.Error(t, err)
}

func TestClientMock_WithTx(t *testing.T) {
	ctx := context.Background()

	var empty Client
	// BeginTx 失败（nil db）
	err := empty.WithTx(ctx, nil, func(_ *sqlx.Tx) error { return nil })
	assert.Error(t, err)

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// 提交路径
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO t (id) VALUES (?)")).WithArgs(1).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	err = cli.WithTx(ctx, nil, func(tx *sqlx.Tx) error {
		_, err := tx.Exec("INSERT INTO t (id) VALUES (?)", 1)
		return err
	})
	require.NoError(t, err)

	// fn 失败 → 回滚
	mock.ExpectBegin()
	mock.ExpectRollback()
	err = cli.WithTx(ctx, nil, func(_ *sqlx.Tx) error { return errors.New("fn failed") })
	require.Error(t, err)
	assert.Equal(t, "fn failed", err.Error())

	// 回滚失败 → 合并错误（fn 内先提交，随后 WithTx 的 Rollback 返回 ErrTxDone）
	mock.ExpectBegin()
	mock.ExpectCommit()
	err = cli.WithTx(ctx, nil, func(tx *sqlx.Tx) error {
		if err := tx.Commit(); err != nil {
			return err
		}
		return errors.New("after commit")
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rollback error")

	// panic → 回滚后重新 panic
	mock.ExpectBegin()
	mock.ExpectRollback()
	assert.Panics(t, func() {
		_ = cli.WithTx(ctx, nil, func(_ *sqlx.Tx) error { panic("oops") })
	})

	// RunInTx 是 WithTx 的别名（提交路径）
	mock.ExpectBegin()
	mock.ExpectCommit()
	require.NoError(t, cli.RunInTx(ctx, nil, func(_ *sqlx.Tx) error { return nil }))

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// BeginTxWithSession / WithTxWithSession 错误路径
// ---------------------------------------------------------------------------

func TestClientMock_BeginTxWithSessionErrors(t *testing.T) {
	ctx := context.Background()

	var empty Client
	_, err := empty.BeginTxWithSession(ctx, nil, nil)
	assert.Error(t, err)

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// 非法变量名 → 连接被关闭并报错
	_, err = cli.BeginTxWithSession(ctx, map[string]string{"bad name": "1"}, nil)
	assert.Error(t, err)

	// SET 语句执行失败 → 连接被关闭并报错
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnError(errors.New("boom"))
	_, err = cli.BeginTxWithSession(ctx, map[string]string{"a": "1"}, nil)
	assert.Error(t, err)

	// 开启事务失败（无 ExpectBegin）→ 连接被关闭并报错
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnResult(sqlmock.NewResult(0, 0))
	_, err = cli.BeginTxWithSession(ctx, map[string]string{"a": "1"}, nil)
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestClientMock_WithTxWithSessionErrors(t *testing.T) {
	ctx := context.Background()

	var empty Client
	err := empty.WithTxWithSession(ctx, nil, nil, func(_ *sql.Tx) error { return nil })
	assert.Error(t, err)

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	// BeginTxWithSession 失败（非法变量名）直接透传
	err = cli.WithTxWithSession(ctx, map[string]string{"bad name": "1"}, nil,
		func(_ *sql.Tx) error { return nil })
	assert.Error(t, err)

	// fn 失败 → 回滚并返回原错误
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectRollback()
	err = cli.WithTxWithSession(ctx, map[string]string{"a": "1"}, nil,
		func(_ *sql.Tx) error { return errors.New("fn failed") })
	require.Error(t, err)
	assert.Equal(t, "fn failed", err.Error())

	// 回滚失败 → 合并错误
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectCommit() // fn 内提交，使 WithTxWithSession 的 Rollback 返回 ErrTxDone
	err = cli.WithTxWithSession(ctx, map[string]string{"a": "1"}, nil, func(tx *sql.Tx) error {
		if err := tx.Commit(); err != nil {
			return err
		}
		return errors.New("after commit")
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rollback error")

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// TxWithConn Commit / Rollback 错误路径
// ---------------------------------------------------------------------------

func TestTxWithConnErrors(t *testing.T) {
	ctx := context.Background()

	// nil 接收者与 nil Tx
	var nilTx *TxWithConn
	assert.ErrorContains(t, nilTx.Commit(), "nil tx")
	assert.ErrorContains(t, nilTx.Rollback(), "nil tx")
	emptyTx := &TxWithConn{}
	assert.ErrorContains(t, emptyTx.Commit(), "nil tx")
	assert.ErrorContains(t, emptyTx.Rollback(), "nil tx")

	cli, mock, closeFn := newMockClient(t)
	defer closeFn()

	vars := map[string]string{"a": "1"}
	mock.ExpectExec(regexp.QuoteMeta("SET SESSION a = 1")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectCommit().WillReturnError(errors.New("commit boom"))
	txwc, err := cli.BeginTxWithSession(ctx, vars, nil)
	require.NoError(t, err)
	err = txwc.Commit()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "commit boom")
	// Commit 已关闭连接，再次 Rollback → ErrTxDone（覆盖回滚错误分支）
	assert.Error(t, txwc.Rollback())

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// NewClient 构造分支（DSN 路径只测到错误返回，不真实连库）
// ---------------------------------------------------------------------------

func TestNewClientOptionsAndFailures(t *testing.T) {
	// 缺 DSN
	_, err := NewClient()
	assert.Error(t, err)

	// DSN 指向不可达地址（端口 1 + 短超时）→ Ping 失败，连接池被关闭
	c, err := NewClient(
		WithDSN(fmt.Sprintf("root:@tcp(127.0.0.1:1)/db?timeout=%s&readTimeout=%s&writeTimeout=%s",
			"300ms", "300ms", "300ms")),
		WithMaxOpenConns(1),
		WithMaxIdleConns(1),
		WithConnMaxLifetime(time.Second),
	)
	assert.Error(t, err, "不可达 DSN 必须返回错误")
	assert.Nil(t, c)

	// 注入 DB 时应用流加载相关默认值
	sqldb, _, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = sqldb.Close() }()
	c, err = NewClient(
		WithDB(sqlx.NewDb(sqldb, "mysql")),
		WithStreamLoadEndpoint("http://fe:8030"),
		WithStreamLoadAuth("u", "p"),
		WithStreamLoadMethod("POST"),
		WithStreamLoadTimeout(3*time.Second),
	)
	require.NoError(t, err)
	assert.Equal(t, "POST", c.streamLoadMethod)
	assert.Equal(t, "http://fe:8030", c.streamLoadEndpoint)
	assert.Equal(t, "u", c.streamLoadUser)
	assert.Equal(t, "p", c.streamLoadPass)
	require.NotNil(t, c.httpClient)
	assert.Equal(t, 3*time.Second, c.httpClient.Timeout)
	_ = c.Close()

	// 注入自定义 http.Client 时不被覆盖
	sqldb2, _, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = sqldb2.Close() }()
	hc := &http.Client{Timeout: time.Minute}
	c, err = NewClient(WithDB(sqlx.NewDb(sqldb2, "mysql")), WithHTTPClient(hc))
	require.NoError(t, err)
	assert.Same(t, hc, c.httpClient)
	assert.Equal(t, "PUT", c.streamLoadMethod, "未指定方法时默认 PUT")
	_ = c.Close()
}
