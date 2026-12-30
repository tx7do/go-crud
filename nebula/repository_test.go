package nebula

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	nebula "github.com/vesoft-inc/nebula-go/v3"

	"github.com/tx7do/go-crud/nebula/mixin"
)

type testPersonDTO struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Age      int64  `json:"age"`
	TenantID int64  `json:"tenant_id,omitempty"`
}

type testPersonEntity struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Age  int64  `json:"age"`
}

type testScopedPersonEntity struct {
	mixin.TenantID
	ID   string `json:"id"`
	Name string `json:"name"`
	Age  int64  `json:"age"`
}

func TestRepository_CreateAndBatchCreate(t *testing.T) {
	fe := &fakeExecutor{}
	repo := newFakeRepo[testPersonDTO, testPersonEntity](t, "person", fe)

	got, err := repo.Create(context.Background(), &testPersonDTO{ID: "p1", Name: "Alice", Age: 30})
	require.NoError(t, err)
	assert.Equal(t, "p1", got.ID)
	require.Len(t, fe.stmts, 2)
	assert.Contains(t, fe.stmts[0], "CREATE TAG IF NOT EXISTS person")
	assert.Contains(t, fe.stmts[1], "INSERT VERTEX person")
	assert.Contains(t, fe.stmts[1], "'p1':('Alice', 30)")

	// 第二次写入不再重复 CREATE TAG
	_, err = repo.BatchCreate(context.Background(), []*testPersonDTO{
		{ID: "p2", Name: "Bob", Age: 25},
		{ID: "p3", Name: "Carol", Age: 28},
	})
	require.NoError(t, err)
	require.Len(t, fe.stmts, 3)
	assert.Contains(t, fe.stmts[2], "'p2':('Bob', 25), 'p3':('Carol', 28)")
}

func TestRepository_GetByIDAndTenantIsolation(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
			}),
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p2", props: map[string]any{"name": "Bob", "age": int64(25), "tenant_id": int64(2)}},
			}),
		},
	}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	// 无 ViewerContext → fail-closed
	_, err := repo.GetByID(context.Background(), "p1")
	assert.Error(t, err)

	// 同租户命中
	got, err := repo.GetByID(tenantCtx(1), "p1")
	require.NoError(t, err)
	assert.Equal(t, "p1", got.ID)
	assert.Equal(t, "Alice", got.Name)
	assert.Equal(t, "FETCH PROP ON person 'p1' YIELD properties(vertex) AS props, id(vertex) AS vid", fe.stmts[0])

	// 异租户折叠为 ErrDocumentNotFound
	_, err = repo.GetByID(tenantCtx(1), "p2")
	assert.ErrorIs(t, err, ErrDocumentNotFound)
}

func TestRepository_UpdateByVID(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			// UpdateByVID 前置归属校验
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
			}),
			// UPDATE 语句响应
			emptyResultSet(),
			// 更新后回读
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice2", "age": int64(31), "tenant_id": int64(1)}},
			}),
		},
	}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	got, err := repo.UpdateByVID(tenantCtx(1), "p1", map[string]any{"name": "Alice2", "age": 31, "tenant_id": 999})
	require.NoError(t, err)
	assert.Equal(t, "Alice2", got.Name)
	require.Len(t, fe.stmts, 3)
	assert.Equal(t, "UPDATE VERTEX ON person 'p1' SET age = 31, name = 'Alice2', tenant_id = 1", fe.stmts[1])
}

func TestRepository_DeleteByVIDAndVIDs(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			// DeleteByVIDs 前置归属查询：仅 p1 属于租户 1
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
				{vid: "p2", props: map[string]any{"name": "Bob", "age": int64(25), "tenant_id": int64(2)}},
			}),
			emptyResultSet(),
		},
	}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	deleted, err := repo.DeleteByVIDs(tenantCtx(1), []string{"p1", "p2"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	require.Len(t, fe.stmts, 2)
	assert.Equal(t, "DELETE VERTEX 'p1' WITH EDGE", fe.stmts[1])
}

func TestRepository_QueryCountExists(t *testing.T) {
	fe := &fakeExecutor{
		responses: []*nebula.ResultSet{
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
			}),
			makeCountResultSet(5),
			makeVertexResultSet([]struct {
				vid   string
				props map[string]any
			}{
				{vid: "p1", props: map[string]any{"name": "Alice", "age": int64(30), "tenant_id": int64(1)}},
			}),
		},
	}
	repo := newFakeRepo[testPersonDTO, testScopedPersonEntity](t, "person", fe)

	items, err := repo.Query(tenantCtx(1), &Query{Where: "age >= 18", Limit: 10})
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t,
		"LOOKUP ON person WHERE (age >= 18) AND tenant_id == 1 YIELD properties(vertex) AS props, id(vertex) AS vid | LIMIT 10",
		fe.stmts[0],
	)

	cnt, err := repo.Count(tenantCtx(1), &Query{Where: "age >= 18"})
	require.NoError(t, err)
	assert.Equal(t, int64(5), cnt)
	assert.Equal(t,
		"LOOKUP ON person WHERE (age >= 18) AND tenant_id == 1 YIELD id(vertex) AS vid | YIELD count(*) AS cnt",
		fe.stmts[1],
	)

	ok, err := repo.Exists(tenantCtx(1), &Query{Where: "name == 'Alice'"})
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t,
		"LOOKUP ON person WHERE (name == 'Alice') AND tenant_id == 1 YIELD properties(vertex) AS props, id(vertex) AS vid | LIMIT 1",
		fe.stmts[2],
	)
}
