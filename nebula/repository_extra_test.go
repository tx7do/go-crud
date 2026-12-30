package nebula

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	nebula "github.com/vesoft-inc/nebula-go/v3"
)

func TestRepository_GuardErrors(t *testing.T) {
	nilClientRepo := NewRepository[testPersonDTO, testPersonEntity](nil, "person", nil, nil)
	_, err := nilClientRepo.Create(context.Background(), &testPersonDTO{ID: "p1"})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	fe := &fakeExecutor{}
	emptyTagRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "", fe)
	_, err = emptyTagRepo.Create(context.Background(), &testPersonDTO{ID: "p1"})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_CreateAndBatchCreate_EdgeCases(t *testing.T) {
	fe := &fakeExecutor{}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	_, err := repo.Create(tenantCtx(1), nil)
	assert.Error(t, err)

	// 无 ViewerContext → fail-closed
	_, err = repo.Create(context.Background(), &testPersonDTO{ID: "p1", Name: "Alice"})
	assert.Error(t, err)

	// BatchCreate 空切片 / 全 nil 切片
	out, err := repo.BatchCreate(tenantCtx(1), nil)
	require.NoError(t, err)
	assert.Nil(t, out)

	out, err = repo.BatchCreate(tenantCtx(1), []*testPersonDTO{nil})
	require.NoError(t, err)
	assert.Nil(t, out)

	// BatchCreate fail-closed
	_, err = repo.BatchCreate(context.Background(), []*testPersonDTO{{ID: "p1", Name: "Alice"}})
	assert.Error(t, err)

	// BatchCreate 租户覆盖（校验生成的 INSERT 语句强制写入 tenant_id = 7）
	out, err = repo.BatchCreate(tenantCtx(7), []*testPersonDTO{{ID: "p1", Name: "Alice", TenantID: 999}})
	require.NoError(t, err)
	require.Len(t, out, 1)
	assert.Equal(t, "p1", out[0].ID)
	require.Len(t, fe.stmts, 2)
	assert.Contains(t, fe.stmts[1], "(7, 'Alice', 0)")

	// 执行失败包装
	feErr := &fakeExecutor{err: errors.New("storage down")}
	errRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", feErr)
	_, err = errRepo.Create(context.Background(), &testPersonDTO{ID: "p1", Name: "Alice"})
	assert.ErrorIs(t, err, ErrInsertDocument)
	_, err = errRepo.BatchCreate(context.Background(), []*testPersonDTO{{ID: "p1", Name: "Alice"}})
	assert.ErrorIs(t, err, ErrBatchInsertDocument)
}

func TestRepository_GetByIDs_EdgeCases(t *testing.T) {
	fe := &fakeExecutor{}
	repo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", fe)

	got, err := repo.GetByIDs(context.Background(), nil)
	require.NoError(t, err)
	assert.Nil(t, got)

	_, err = repo.GetByIDs(context.Background(), []string{""})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	feErr := &fakeExecutor{err: errors.New("timeout")}
	errRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", feErr)
	_, err = errRepo.GetByIDs(context.Background(), []string{"p1"})
	assert.ErrorIs(t, err, ErrGetDocument)
}

func TestRepository_UpdateByVID_EdgeCases(t *testing.T) {
	fe := &fakeExecutor{}
	repo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", fe)

	_, err := repo.UpdateByVID(context.Background(), "", map[string]any{"name": "x"})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByVID(context.Background(), "p1", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByVID(context.Background(), "p1", "not-an-object")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByVID(context.Background(), "p1", map[string]any{"id": "p2", "name": nil})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	feErr := &fakeExecutor{err: errors.New("write failed")}
	errRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", feErr)
	_, err = errRepo.UpdateByVID(context.Background(), "p1", map[string]any{"name": "x"})
	assert.ErrorIs(t, err, ErrUpdateDocument)
}

func TestRepository_DeleteByVID_AndEdgeCases(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			// DeleteByVID 租户命中
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
			}),
			emptyResultSet(),
			// DeleteByVID 异租户未命中
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p2", props: map[string]any{"name": "Bob", "age": int64(25), "tenant_id": int64(2)}},
			}),
		},
	}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	assert.ErrorIs(t, repo.DeleteByVID(tenantCtx(1), ""), ErrInvalidRequest)
	require.NoError(t, repo.DeleteByVID(tenantCtx(1), "p1"))
	assert.ErrorIs(t, repo.DeleteByVID(tenantCtx(1), "p2"), ErrDocumentNotFound)

	deleted, err := repo.DeleteByVIDs(tenantCtx(1), nil)
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)

	unscoped := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", &fakeExecutor{})
	_, err = unscoped.DeleteByVIDs(context.Background(), []string{""})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	errRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", &fakeExecutor{err: errors.New("delete failed")})
	_, err = errRepo.DeleteByVIDs(context.Background(), []string{"p1"})
	assert.ErrorIs(t, err, ErrDeleteDocument)
}

func TestRepository_QueryCountExists_EdgeCases(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			emptyResultSet(), // Query nil
			emptyResultSet(), // Count nil
			emptyResultSet(), // Exists false
		},
	}
	repo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", fe)

	items, err := repo.Query(context.Background(), nil)
	require.NoError(t, err)
	assert.Nil(t, items)

	cnt, err := repo.Count(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, int64(0), cnt)

	ok, err := repo.Exists(context.Background(), nil)
	require.NoError(t, err)
	assert.False(t, ok)

	errRepo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", &fakeExecutor{err: errors.New("query failed")})
	_, err = errRepo.Query(context.Background(), &Query{})
	assert.ErrorIs(t, err, ErrSearchDocument)
	_, err = errRepo.Count(context.Background(), &Query{})
	assert.ErrorIs(t, err, ErrSearchDocument)
	_, err = errRepo.Exists(context.Background(), &Query{})
	assert.ErrorIs(t, err, ErrSearchDocument)
}

func TestValueWrapperToAny(t *testing.T) {
	rs := makeVertexResultSet([]struct {
		vid   string
		props map[string]any
	}{
		{
			vid: "v1",
			props: map[string]any{
				"n": nil,
				"b": true,
				"i": int64(42),
				"f": 3.5,
				"s": "ok",
			},
		},
	})
	rec, err := rs.GetRowValuesByIndex(0)
	require.NoError(t, err)
	pw, err := rec.GetValueByColName("props")
	require.NoError(t, err)
	pm, err := pw.AsMap()
	require.NoError(t, err)

	assert.Nil(t, valueWrapperToAny(pm["n"]))
	assert.Equal(t, true, valueWrapperToAny(pm["b"]))
	assert.Equal(t, int64(42), valueWrapperToAny(pm["i"]))
	assert.Equal(t, 3.5, valueWrapperToAny(pm["f"]))
	assert.Equal(t, "ok", valueWrapperToAny(pm["s"]))
}
