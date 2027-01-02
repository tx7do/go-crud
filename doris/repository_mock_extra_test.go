package doris

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/doris/query"
)

// repository_mock_extra_test.go：Repository Update/UpdateX/Upsert/软删除/
// BatchInsert/BatchInsertStruct/ListWithPagination 的全离线覆盖（sqlmock）。

// softEntity 含 deleted_at 字段，用于软删除路径。
type softEntity struct {
	ID        int        `db:"id"`
	DeletedAt *time.Time `db:"deleted_at"`
}

// noPkEntity 无主键字段（无 id 列、无 pk tag），用于 Update/Upsert 主键缺失分支。
type noPkEntity struct {
	Name string `db:"name"`
}

// newTypedRepo 以任意实体类型构建 sqlmock 仓库。
func newTypedRepo[T any](t *testing.T, table string) (*Repository[T, T], sqlmock.Sqlmock, func()) {
	t.Helper()
	client, mock, cleanup := newMockClient(t)
	repo := NewRepository[T, T](client, mapper.NewCopierMapper[T, T](), table, log.GetLogger())
	return repo, mock, cleanup
}

// ---------------------------------------------------------------------------
// Update
// ---------------------------------------------------------------------------

func TestRepositoryMock_Update(t *testing.T) {
	repo, mock, cleanup := newTypedRepo[clientRowEntity](t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 成功：更新非主键字段并回读
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("nine", 9).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(9).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(9, "nine"))
	updated, err := repo.Update(ctx, &clientRowEntity{ID: 9, Name: "nine"}, nil)
	require.NoError(t, err)
	require.NotNil(t, updated)
	assert.Equal(t, 9, updated.ID)
	assert.Equal(t, "nine", updated.Name)

	// updateMask 限定字段（按列名命中）
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("renamed", 1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(1, "renamed"))
	updated, err = repo.Update(ctx, &clientRowEntity{ID: 1, Name: "renamed"},
		&fieldmaskpb.FieldMask{Paths: []string{"name"}})
	require.NoError(t, err)
	assert.NotNil(t, updated)

	// 回读为空 → 返回 (nil, nil)
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("x", 2).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}))
	updated, err = repo.Update(ctx, &clientRowEntity{ID: 2, Name: "x"}, nil)
	require.NoError(t, err)
	assert.Nil(t, updated)

	// 结构性错误
	_, err = (&Repository[clientRowEntity, clientRowEntity]{}).Update(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = NewRepository[clientRowEntity, clientRowEntity](nil, nil, "", nil).Update(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = repo.Update(ctx, nil, nil)
	assert.Error(t, err)

	// 无主键字段
	repoNoPk, _, cleanupNoPk := newTypedRepo[noPkEntity](t, "nodes")
	defer cleanupNoPk()
	_, err = repoNoPk.Update(ctx, &noPkEntity{Name: "a"}, nil)
	assert.ErrorContains(t, err, "primary key field not found")

	// 无可更新列（无 mask 且其余字段全零值）
	_, err = repo.Update(ctx, &clientRowEntity{ID: 3}, nil)
	assert.ErrorContains(t, err, "no columns to update")

	// updateMask 未命中任何字段
	_, err = repo.Update(ctx, &clientRowEntity{ID: 3, Name: "x"},
		&fieldmaskpb.FieldMask{Paths: []string{"other"}})
	assert.ErrorContains(t, err, "no columns to update")

	// 执行失败
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("y", 4).
		WillReturnError(errors.New("boom"))
	_, err = repo.Update(ctx, &clientRowEntity{ID: 4, Name: "y"}, nil)
	assert.ErrorContains(t, err, "update failed")

	// 回读失败
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("y", 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(5).
		WillReturnError(errors.New("boom"))
	_, err = repo.Update(ctx, &clientRowEntity{ID: 5, Name: "y"}, nil)
	assert.ErrorContains(t, err, "read updated record failed")

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// UpdateX
// ---------------------------------------------------------------------------

func TestRepositoryMock_UpdateX(t *testing.T) {
	repo, mock, cleanup := newTypedRepo[clientRowEntity](t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 成功
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("nine", 9).
		WillReturnResult(sqlmock.NewResult(0, 1))
	rows, err := repo.UpdateX(ctx, &clientRowEntity{ID: 9, Name: "nine"}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 结构性错误
	_, err = (&Repository[clientRowEntity, clientRowEntity]{}).UpdateX(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = NewRepository[clientRowEntity, clientRowEntity](nil, nil, "", nil).UpdateX(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = repo.UpdateX(ctx, nil, nil)
	assert.Error(t, err)

	// 无主键字段
	repoNoPk, _, cleanupNoPk := newTypedRepo[noPkEntity](t, "nodes")
	defer cleanupNoPk()
	_, err = repoNoPk.UpdateX(ctx, &noPkEntity{Name: "a"}, nil)
	assert.ErrorContains(t, err, "primary key field not found")

	// 无可更新列
	_, err = repo.UpdateX(ctx, &clientRowEntity{ID: 3}, nil)
	assert.ErrorContains(t, err, "no columns to update")

	// 执行失败
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("y", 4).
		WillReturnError(errors.New("boom"))
	_, err = repo.UpdateX(ctx, &clientRowEntity{ID: 4, Name: "y"}, nil)
	assert.ErrorContains(t, err, "update failed")

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// Upsert
// ---------------------------------------------------------------------------

func TestRepositoryMock_Upsert(t *testing.T) {
	repo, mock, cleanup := newTypedRepo[clientRowEntity](t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 插入成功直接返回
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(1, "a").
		WillReturnResult(sqlmock.NewResult(1, 1))
	got, err := repo.Upsert(ctx, &clientRowEntity{ID: 1, Name: "a"}, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "a", got.Name)

	// 插入失败 → 按主键更新 → 回读成功
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(2, "b").
		WillReturnError(errors.New("dup"))
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("b", 2).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(2, "b"))
	got, err = repo.Upsert(ctx, &clientRowEntity{ID: 2, Name: "b"}, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 2, got.ID)

	// 插入失败 + 无主键
	repoNoPk, mockNoPk, cleanupNoPk := newTypedRepo[noPkEntity](t, "nodes")
	defer cleanupNoPk()
	mockNoPk.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (name) VALUES (?)")).
		WithArgs("x").
		WillReturnError(errors.New("dup"))
	_, err = repoNoPk.Upsert(ctx, &noPkEntity{Name: "x"}, nil)
	assert.ErrorContains(t, err, "primary key not found")

	// 插入失败 + 更新执行失败
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(3, "c").
		WillReturnError(errors.New("dup"))
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("c", 3).
		WillReturnError(errors.New("boom"))
	_, err = repo.Upsert(ctx, &clientRowEntity{ID: 3, Name: "c"}, nil)
	assert.ErrorContains(t, err, "upsert update failed")

	// 插入失败 + 无可更新列
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(4, "").
		WillReturnError(errors.New("dup"))
	_, err = repo.Upsert(ctx, &clientRowEntity{ID: 4}, nil)
	assert.ErrorContains(t, err, "no columns to update")

	// 插入失败 + 更新成功 + 回读失败
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(5, "e").
		WillReturnError(errors.New("dup"))
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("e", 5).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(5).
		WillReturnError(errors.New("boom"))
	_, err = repo.Upsert(ctx, &clientRowEntity{ID: 5, Name: "e"}, nil)
	assert.ErrorContains(t, err, "read upserted record failed")

	// 插入失败 + 更新成功 + 回读为空 → (nil, nil)
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id,name) VALUES (?,?)")).
		WithArgs(6, "f").
		WillReturnError(errors.New("dup"))
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE nodes UPDATE name = ? WHERE id = ?")).
		WithArgs("f", 6).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT * FROM nodes WHERE id = ? LIMIT 1")).
		WithArgs(6).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}))
	got, err = repo.Upsert(ctx, &clientRowEntity{ID: 6, Name: "f"}, nil)
	require.NoError(t, err)
	assert.Nil(t, got)

	// 结构性错误
	_, err = (&Repository[clientRowEntity, clientRowEntity]{}).Upsert(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = NewRepository[clientRowEntity, clientRowEntity](nil, nil, "", nil).Upsert(ctx, &clientRowEntity{}, nil)
	assert.Error(t, err)
	_, err = repo.Upsert(ctx, nil, nil)
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// 软删除 / Delete 补充分支
// ---------------------------------------------------------------------------

func TestRepositoryMock_SoftDelete(t *testing.T) {
	repo, mock, cleanup := newTypedRepo[softEntity](t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 软删除成功（qb 条件）
	qb := query.NewQueryBuilder("nodes", nil)
	qb.Where("id = ?", 1)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE nodes SET deleted_at = now() WHERE id = ?")).
		WithArgs(1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	rows, err := repo.SoftDelete(ctx, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 软删除：无 WHERE 条件（全表置 deleted_at）
	mock.ExpectExec(regexp.QuoteMeta("UPDATE nodes SET deleted_at = now()")).
		WillReturnResult(sqlmock.NewResult(0, 5))
	rows, err = repo.SoftDelete(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(5), rows)

	// 软删除执行失败
	qb2 := query.NewQueryBuilder("nodes", nil)
	qb2.Where("id = ?", 2)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE nodes SET deleted_at = now() WHERE id = ?")).
		WithArgs(2).
		WillReturnError(errors.New("boom"))
	_, err = repo.SoftDelete(ctx, qb2)
	assert.ErrorContains(t, err, "delete failed")

	// 硬删除带 WHERE（复用同一仓库，验证 DELETE 路径）
	qb3 := query.NewQueryBuilder("nodes", nil)
	qb3.Where("id = ?", 3)
	mock.ExpectExec(regexp.QuoteMeta("DELETE FROM nodes WHERE id = ?")).
		WithArgs(3).
		WillReturnResult(sqlmock.NewResult(0, 1))
	rows, err = repo.Delete(ctx, qb3, true)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	// 结构性错误
	_, err = (&Repository[softEntity, softEntity]{}).Delete(ctx, nil, true)
	assert.Error(t, err)
	_, err = NewRepository[softEntity, softEntity](nil, nil, "", nil).Delete(ctx, nil, true)
	assert.Error(t, err)

	require.NoError(t, mock.ExpectationsWereMet())
}

// ---------------------------------------------------------------------------
// Repository.BatchInsert / BatchInsertStruct（map / struct 切片路径）
// ---------------------------------------------------------------------------

func TestRepositoryMock_RepoBatchInsert(t *testing.T) {
	repo, mock, _, cleanup := newMockRepo(t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 结构体切片：批量两行（单列 → 每行一个占位符元组）
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id) VALUES (?),(?)")).
		WithArgs(1, 2).
		WillReturnResult(sqlmock.NewResult(0, 2))
	require.NoError(t, repo.BatchInsert(ctx, []*NoDeleted{{ID: 1}, {ID: 2}}))

	// map 切片：单列（多键 map 列序随机，故用单键）
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id) VALUES (?)")).
		WithArgs(int64(7)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, repo.BatchInsert(ctx, []map[string]any{{"id": int64(7)}}))

	// 执行失败
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id) VALUES (?)")).
		WithArgs(9).
		WillReturnError(errors.New("boom"))
	assert.Error(t, repo.BatchInsert(ctx, []*NoDeleted{{ID: 9}}))

	// 非切片入参
	assert.ErrorContains(t, repo.BatchInsert(ctx, 42), "input must be slice or array")
	assert.ErrorContains(t, repo.BatchInsert(ctx, "x"), "input must be slice or array")

	// 空切片
	assert.NoError(t, repo.BatchInsert(ctx, []*NoDeleted{}))

	// 空列（无可导出字段的元素）→ no columns to insert
	assert.ErrorContains(t, repo.BatchInsert(ctx, []struct{}{{}}), "no columns to insert")

	// 结构性错误
	assert.Error(t, (&Repository[NoDeleted, NoDeleted]{}).BatchInsert(ctx, []*NoDeleted{{ID: 1}}))
	assert.Error(t, NewRepository[NoDeleted, NoDeleted](nil, nil, "", nil).BatchInsert(ctx, []*NoDeleted{{ID: 1}}))

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRepositoryMock_RepoBatchInsertStruct(t *testing.T) {
	repo, mock, _, cleanup := newMockRepo(t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 成功
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO nodes (id) VALUES (?)")).
		WithArgs(1).
		WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, repo.BatchInsertStruct(ctx, []*NoDeleted{{ID: 1}}))

	// 非切片 / 空切片
	assert.ErrorContains(t, repo.BatchInsertStruct(ctx, 42), "input must be slice or array")
	assert.NoError(t, repo.BatchInsertStruct(ctx, []*NoDeleted{}))
}

// ---------------------------------------------------------------------------
// ListWithPagination（PaginationRequest 版本）
// ---------------------------------------------------------------------------

func TestRepositoryMock_ListWithPagination(t *testing.T) {
	repo, mock, cleanup := newTypedRepo[clientRowEntity](t, "nodes")
	defer cleanup()
	ctx := context.Background()

	// 结构性错误
	_, err := repo.ListWithPagination(ctx, nil)
	assert.ErrorContains(t, err, "pagination request is nil")
	_, err = (&Repository[clientRowEntity, clientRowEntity]{}).ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.Error(t, err)
	_, err = NewRepository[clientRowEntity, clientRowEntity](nil, nil, "", nil).ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.Error(t, err)

	// 空请求：默认分支施加 no-paging 兜底 limit
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnRows(countRows(2))
	mock.ExpectQuery(`SELECT \* FROM nodes LIMIT \d+`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(1, "a").AddRow(2, "b"))
	res, err := repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, int64(2), res.Total)
	assert.Len(t, res.Items, 2)

	// offset 分页 + 排序 + 字段掩码
	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_OffsetBased{
			OffsetBased: &paginationV1.OffsetBasedPagination{Offset: 10, Limit: 5},
		},
		Sorting: []*paginationV1.Sorting{
			{Field: "name", Direction: paginationV1.Sorting_DESC},
		},
		FieldMask: &fieldmaskpb.FieldMask{Paths: []string{"id", "name"}},
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnRows(countRows(3))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT `id`, `name` FROM nodes ORDER BY name DESC") + " LIMIT \\d+ OFFSET \\d+").
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}).AddRow(3, "c"))
	res, err = repo.ListWithPagination(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, int64(3), res.Total)
	assert.Len(t, res.Items, 1)

	// page 分页
	reqPage := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_PageBased{
			PageBased: &paginationV1.PageBasedPagination{Page: 2, PageSize: 10},
		},
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnRows(countRows(0))
	mock.ExpectQuery(`SELECT \* FROM nodes LIMIT \d+ OFFSET \d+`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}))
	_, err = repo.ListWithPagination(ctx, reqPage)
	require.NoError(t, err)

	// token 分页（无效 token 仅加 LIMIT）+ order_by 字符串
	reqToken := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_TokenBased{
			TokenBased: &paginationV1.TokenBasedPagination{Token: "not-valid-token", PageSize: 10},
		},
		OrderBy: transStringPtr("created_at desc"),
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnRows(countRows(0))
	mock.ExpectQuery(`SELECT \* FROM nodes ORDER BY created_at DESC LIMIT \d+`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "name"}))
	_, err = repo.ListWithPagination(ctx, reqToken)
	require.NoError(t, err)

	// 计数失败
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnError(errors.New("boom"))
	_, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.Error(t, err)

	// 列表失败
	mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(1) FROM nodes")).
		WillReturnRows(countRows(0))
	mock.ExpectQuery(`SELECT \* FROM nodes`).
		WillReturnError(errors.New("boom"))
	_, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.ErrorContains(t, err, "list query failed")

	require.NoError(t, mock.ExpectationsWereMet())
}

// transStringPtr 返回 string 指针（测试辅助）。
func transStringPtr(s string) *string { return &s }
