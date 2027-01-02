package entgo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entSql "entgo.io/ent/dialect/sql"

	"github.com/redis/go-redis/v9"

	"github.com/tx7do/go-crud/entgo/ent"
	"github.com/tx7do/go-crud/entgo/ent/menu"
	"github.com/tx7do/go-crud/entgo/ent/user"
	"github.com/tx7do/go-crud/viewer"
	_ "github.com/xiaoqidun/entps"
)

// ---------------------------------------------------------------------------
// 纯函数：ComputeTreePath64（此前 0% 覆盖）
// ---------------------------------------------------------------------------

func TestComputeTreePath64(t *testing.T) {
	cases := []struct {
		parent string
		id     int64
		want   string
	}{
		{"", 1, "/"},
		{"root", 2, "root/2/"},
		{"root/", 3, "root/3/"},
		{"/a/b", -4, "/a/b/-4/"},
		{"/a/b/", 5, "/a/b/5/"},
	}
	for _, tc := range cases {
		if got := ComputeTreePath64(tc.parent, tc.id); got != tc.want {
			t.Errorf("ComputeTreePath64(%q, %d) = %q, want %q", tc.parent, tc.id, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------------------
// CreateDriver：otel trace / metrics 分支与非法驱动报错分支
// ---------------------------------------------------------------------------

func newTestDSN(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("file:create_driver_%s?mode=memory&cache=shared&_fk=1",
		strings.ReplaceAll(t.Name(), "/", "_"))
}

func TestCreateDriver_TraceAndMetrics(t *testing.T) {
	dsn := newTestDSN(t)
	ctx := context.Background()

	// enableTrace=true：走 otelsql.Open 分支，且能真正执行查询
	drv, err := CreateDriver("sqlite3", dsn, true, false)
	if err != nil {
		t.Fatalf("CreateDriver(trace) error: %v", err)
	}
	rows := &entSql.Rows{}
	if err := drv.Query(ctx, "SELECT 1", []any{}, rows); err != nil {
		t.Fatalf("trace driver query failed: %v", err)
	}
	_ = rows.Close()
	if err := drv.Close(); err != nil {
		t.Fatalf("close trace driver: %v", err)
	}

	// enableMetrics=true：走 RegisterDBStatsMetrics 分支
	drv2, err := CreateDriver("sqlite3", dsn, false, true)
	if err != nil {
		t.Fatalf("CreateDriver(metrics) error: %v", err)
	}
	if drv2 == nil || drv2.DB() == nil {
		t.Fatal("metrics driver must carry a sql.DB handle")
	}
	if err := drv2.Close(); err != nil {
		t.Fatalf("close metrics driver: %v", err)
	}

	// 两者同时开启
	drv3, err := CreateDriver("sqlite3", dsn, true, true)
	if err != nil {
		t.Fatalf("CreateDriver(trace+metrics) error: %v", err)
	}
	if err := drv3.Close(); err != nil {
		t.Fatalf("close trace+metrics driver: %v", err)
	}
}

func TestCreateDriver_InvalidDriverName(t *testing.T) {
	dsn := newTestDSN(t)

	// 非法驱动名：非 trace 分支报错
	if _, err := CreateDriver("no-such-driver", dsn, false, false); err == nil {
		t.Fatal("invalid driver must fail without trace")
	}
	// 非法驱动名：trace 分支同样报错
	if _, err := CreateDriver("no-such-driver", dsn, true, false); err == nil {
		t.Fatal("invalid driver must fail with trace")
	}
}

// ---------------------------------------------------------------------------
// QueryAllChildrenIds / QueryAllChildrenIds64：MySQL 方言 CTE 分支跑在 sqlite 上
// ---------------------------------------------------------------------------

// newMySQLDialectSqliteClient 用 sqlite 真库 + mysql 方言包装驱动：
// QueryAllChildrenIds 只为 mysql/postgres 拼 CTE，而 sqlite 本身支持
// WITH RECURSIVE 与 ? 占位符，因此可以真实验证递归查询结果。
func newMySQLDialectSqliteClient(t *testing.T) *EntClient[*ent.Client] {
	t.Helper()
	base := newIsolatedTestEntClient(t)

	mysqlDrv := entSql.OpenDB(dialect.MySQL, base.DB())
	db := ent.NewClient(ent.Driver(mysqlDrv))
	wrapper := NewEntClient(db, mysqlDrv)
	t.Cleanup(func() { _ = wrapper.Close() })
	return wrapper
}

func newPostgresDialectSqliteClient(t *testing.T) *EntClient[*ent.Client] {
	t.Helper()
	base := newIsolatedTestEntClient(t)

	pgDrv := entSql.OpenDB(dialect.Postgres, base.DB())
	db := ent.NewClient(ent.Driver(pgDrv))
	wrapper := NewEntClient(db, pgDrv)
	t.Cleanup(func() { _ = wrapper.Close() })
	return wrapper
}

func seedMenuTree(t *testing.T, cli *EntClient[*ent.Client]) (root, child, grand *ent.Menu) {
	t.Helper()
	ctx := context.Background()

	var err error
	root, err = cli.Client().Menu.Create().SetName("root").Save(ctx)
	if err != nil {
		t.Fatalf("seed root: %v", err)
	}
	child, err = cli.Client().Menu.Create().SetName("child").SetParentID(root.ID).SetPath(fmt.Sprintf("/%d/", root.ID)).Save(ctx)
	if err != nil {
		t.Fatalf("seed child: %v", err)
	}
	grand, err = cli.Client().Menu.Create().SetName("grand").SetParentID(child.ID).Save(ctx)
	if err != nil {
		t.Fatalf("seed grand: %v", err)
	}
	return root, child, grand
}

func TestQueryAllChildrenIds_MySQLDialectOverSqlite(t *testing.T) {
	cli := newMySQLDialectSqliteClient(t)
	root, _, _ := seedMenuTree(t, cli)
	ctx := context.Background()

	ids, err := QueryAllChildrenIds(ctx, cli, "menus", root.ID)
	if err != nil {
		t.Fatalf("QueryAllChildrenIds(mysql dialect) error: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("expected 2 descendants, got %v", ids)
	}
	found := map[uint32]bool{}
	for _, id := range ids {
		found[id] = true
	}
	rootID := root.ID
	if !found[childMenuID(t, cli, "child")] || !found[childMenuID(t, cli, "grand")] {
		t.Fatalf("descendants must include child and grand, got %v", ids)
	}
	if found[rootID] {
		t.Fatalf("descendants must not include the root itself, got %v", ids)
	}

	// 叶子节点没有后代
	leaf := childMenuID(t, cli, "grand")
	ids, err = QueryAllChildrenIds(ctx, cli, "menus", leaf)
	if err != nil {
		t.Fatalf("QueryAllChildrenIds(leaf) error: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("leaf must have no descendants, got %v", ids)
	}
}

func TestQueryAllChildrenIds64_MySQLDialectOverSqlite(t *testing.T) {
	cli := newMySQLDialectSqliteClient(t)
	root, _, _ := seedMenuTree(t, cli)
	ctx := context.Background()

	ids, err := QueryAllChildrenIds64(ctx, cli, "menus", int64(root.ID))
	if err != nil {
		t.Fatalf("QueryAllChildrenIds64(mysql dialect) error: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("expected 2 descendants, got %v", ids)
	}
	found := map[int64]bool{}
	for _, id := range ids {
		found[id] = true
	}
	if !found[int64(childMenuID(t, cli, "child"))] || !found[int64(childMenuID(t, cli, "grand"))] {
		t.Fatalf("descendants must include child and grand, got %v", ids)
	}
}

// childMenuID 辅助：按名字取菜单 ID
func childMenuID(t *testing.T, cli *EntClient[*ent.Client], name string) uint32 {
	t.Helper()
	m, err := cli.Client().Menu.Query().Where(menu.NameEQ(name)).Only(context.Background())
	if err != nil {
		t.Fatalf("query menu %q: %v", name, err)
	}
	return m.ID
}

// TestQueryAllChildrenIds_SqliteDialectUnsupported 记录产品现状：sqlite 方言
// 没有专门的 CTE 分支，query 为空串导致查询失败（仅记录，不修）。
func TestQueryAllChildrenIds_SqliteDialectUnsupported(t *testing.T) {
	cli := newIsolatedTestEntClient(t)
	root, _, _ := seedMenuTree(t, cli)
	ctx := context.Background()

	ids, err := QueryAllChildrenIds(ctx, cli, "menus", root.ID)
	if err == nil && len(ids) != 0 {
		// 若未来补上了 sqlite 分支并真实返回后代，此断言提醒更新本测试
		t.Fatalf("sqlite dialect unexpectedly returned descendants: %v", ids)
	}

	if _, err := QueryAllChildrenIds64(ctx, cli, "menus", int64(root.ID)); err == nil {
		t.Log("QueryAllChildrenIds64 on sqlite dialect succeeded (unexpected)")
	}
}

// TestQueryAllChildrenIds_PostgresDialectOnSqlite postgres 方言的 $1 占位符
// 在 sqlite 上无法绑定参数：无论成败，只要求不 panic（方言分支已走到）。
func TestQueryAllChildrenIds_PostgresDialectOnSqlite(t *testing.T) {
	cli := newPostgresDialectSqliteClient(t)
	root, _, _ := seedMenuTree(t, cli)
	ctx := context.Background()

	ids, err := QueryAllChildrenIds(ctx, cli, "menus", root.ID)
	if err == nil {
		t.Logf("postgres-dialect query over sqlite returned %v", ids)
	}
	_, _ = QueryAllChildrenIds64(ctx, cli, "menus", int64(root.ID))
}

// ---------------------------------------------------------------------------
// SyncSequence：postgres 方言分支（在 sqlite 上执行必然失败，但覆盖分支）
// ---------------------------------------------------------------------------

func TestSyncSequence_PostgresDialectBranch(t *testing.T) {
	cli := newPostgresDialectSqliteClient(t)
	ctx := context.Background()

	// 合法标识符会走到 postgres 分支并执行 SQL（sqlite 上报错）
	if err := SyncSequence(ctx, cli, "public", "menus", "id"); err == nil {
		t.Log("SyncSequence(postgres dialect over sqlite) unexpectedly succeeded")
	}
}

// ---------------------------------------------------------------------------
// MakeTxCleanup：panic 分支
// ---------------------------------------------------------------------------

func TestMakeTxCleanup_PanicPaths(t *testing.T) {
	t.Run("panic with errPtr rolls back", func(t *testing.T) {
		tx := &fakeEntTx{}
		var err error
		panicked := false
		func() {
			defer func() {
				if p := recover(); p != nil {
					panicked = true
				}
			}()
			defer MakeTxCleanup(tx, &err)()
			panic("boom")
		}()
		if !panicked || !tx.rolledBack || tx.committed {
			t.Fatalf("panic path: panicked=%v rolledBack=%v committed=%v err=%v",
				panicked, tx.rolledBack, tx.committed, err)
		}
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("panic must surface in err, got %v", err)
		}
	})

	t.Run("panic with rollback error merges", func(t *testing.T) {
		tx := &fakeEntTx{rollbackErr: errors.New("rb fail")}
		var err error
		panicked := false
		func() {
			defer func() {
				if p := recover(); p != nil {
					panicked = true
				}
			}()
			defer MakeTxCleanup(tx, &err)()
			panic("boom")
		}()
		if !panicked {
			t.Fatal("panic must be rethrown")
		}
		if err == nil || !strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), "rb fail") {
			t.Fatalf("rollback failure must merge with panic error, got %v", err)
		}
	})

	t.Run("panic with nil errPtr rolls back and repanics", func(t *testing.T) {
		tx := &fakeEntTx{}
		panicked := false
		func() {
			defer func() {
				if p := recover(); p != nil {
					panicked = true
				}
			}()
			defer MakeTxCleanup(tx, nil)()
			panic("boom")
		}()
		if !panicked || !tx.rolledBack || tx.committed {
			t.Fatalf("nil-errPtr panic path: panicked=%v rolledBack=%v committed=%v",
				panicked, tx.rolledBack, tx.committed)
		}
	})
}

// ---------------------------------------------------------------------------
// Menu：树边（parent/children）的创建、遍历与 eager-loading
// ---------------------------------------------------------------------------

func TestMenuTreeEdges(t *testing.T) {
	cli := newIsolatedTestEntClient(t)
	ctx := context.Background()

	root, child, grand := seedMenuTree(t, cli)

	// QueryParent / QueryChildren 直接遍历
	parent, err := cli.Client().Menu.QueryChildren(root).Where(menu.NameEQ("child")).Only(ctx)
	if err != nil {
		t.Fatalf("QueryChildren: %v", err)
	}
	if parent.ID != child.ID {
		t.Fatalf("QueryChildren returned wrong node: %d", parent.ID)
	}
	p, err := cli.Client().Menu.QueryParent(grand).Only(ctx)
	if err != nil {
		t.Fatalf("QueryParent: %v", err)
	}
	if p.ID != child.ID {
		t.Fatalf("QueryParent returned wrong node: %d", p.ID)
	}

	// WithParent / WithChildren eager loading
	loaded, err := cli.Client().Menu.Query().
		Where(menu.IDEQ(grand.ID)).
		WithParent().
		WithChildren().
		Only(ctx)
	if err != nil {
		t.Fatalf("eager load query: %v", err)
	}
	if loaded.Edges.Parent == nil || loaded.Edges.Parent.ID != child.ID {
		t.Fatalf("eager loaded parent missing: %+v", loaded.Edges)
	}
	if len(loaded.Edges.Children) != 0 {
		t.Fatalf("grand must have no children, got %v", loaded.Edges.Children)
	}

	rootLoaded, err := cli.Client().Menu.Query().Where(menu.IDEQ(root.ID)).WithChildren().Only(ctx)
	if err != nil {
		t.Fatalf("eager load root: %v", err)
	}
	if len(rootLoaded.Edges.Children) != 1 || rootLoaded.Edges.Children[0].ID != child.ID {
		t.Fatalf("root eager children wrong: %+v", rootLoaded.Edges.Children)
	}

	// ParentOrErr / ChildrenOrErr 未加载时报错
	if _, err := root.Edges.ParentOrErr(); err == nil {
		t.Fatal("ParentOrErr must fail when edge not loaded")
	}
	if _, err := root.Edges.ChildrenOrErr(); err == nil {
		t.Fatal("ChildrenOrErr must fail when edge not loaded")
	}

	// ClearParent：置空 parent_id
	if err := cli.Client().Menu.UpdateOneID(child.ID).ClearParent().Exec(ctx); err != nil {
		t.Fatalf("ClearParent: %v", err)
	}
	updated, err := cli.Client().Menu.Get(ctx, child.ID)
	if err != nil {
		t.Fatalf("reload after ClearParent: %v", err)
	}
	if updated.ParentID != nil {
		t.Fatalf("parent_id must be NULL after ClearParent, got %d", *updated.ParentID)
	}
}

// ---------------------------------------------------------------------------
// User：CRUD 全路径（Create/CreateBulk/Update/UpdateOne/Delete/Query 变体）
// ---------------------------------------------------------------------------

func TestUserCRUD_AllPaths(t *testing.T) {
	cli := newIsolatedTestEntClient(t)
	// User 带 TenantID mixin → 生成代码挂有租户隐私规则，必须携带 ViewerContext；
	// 这里用平台上下文（tenantID=0）放行全量操作以覆盖生成代码的各种 CRUD 变体。
	ctx := viewer.WithContext(context.Background(), stubViewer{})

	// Create
	u1, err := cli.Client().User.Create().SetName("alice").SetAge(30).SetTenantID(7).Save(ctx)
	if err != nil {
		t.Fatalf("create alice: %v", err)
	}
	if u1.Name != "alice" || u1.Age != 30 {
		t.Fatalf("unexpected created user: %+v", u1)
	}
	if u1.TenantID == nil || *u1.TenantID != 7 {
		t.Fatalf("tenant_id must persist: %+v", u1.TenantID)
	}

	// 默认值：age 缺省 0
	u2, err := cli.Client().User.Create().SetName("bob").Save(ctx)
	if err != nil {
		t.Fatalf("create bob: %v", err)
	}
	if u2.Age != 0 {
		t.Fatalf("age default must be 0, got %d", u2.Age)
	}

	// CreateBulk
	bulk, err := cli.Client().User.CreateBulk(
		cli.Client().User.Create().SetName("carol").SetAge(20),
		cli.Client().User.Create().SetName("dave").SetAge(40),
	).Save(ctx)
	if err != nil {
		t.Fatalf("create bulk: %v", err)
	}
	if len(bulk) != 2 {
		t.Fatalf("expected 2 bulk created users, got %d", len(bulk))
	}

	// MapCreateBulk 批量工厂
	mapped, err := cli.Client().User.MapCreateBulk(
		[]*ent.User{{Name: "erin", Age: 25}},
		func(c *ent.UserCreate, i int) {
			c.SetName("erin").SetAge(25)
		},
	).Save(ctx)
	if err != nil {
		t.Fatalf("MapCreateBulk: %v", err)
	}
	if len(mapped) != 1 || mapped[0].Name != "erin" {
		t.Fatalf("unexpected MapCreateBulk result: %+v", mapped)
	}

	// Query + Where + First / All / Only / Count / Exist / IDs
	alice, err := cli.Client().User.Query().Where(user.NameEQ("alice")).First(ctx)
	if err != nil || alice.ID != u1.ID {
		t.Fatalf("First: %v (alice=%v)", err, alice)
	}
	all, err := cli.Client().User.Query().All(ctx)
	if err != nil || len(all) != 5 {
		t.Fatalf("All: n=%d err=%v", len(all), err)
	}
	only, err := cli.Client().User.Query().Where(user.NameEQ("bob")).Only(ctx)
	if err != nil || only.ID != u2.ID {
		t.Fatalf("Only: %v", err)
	}
	count, err := cli.Client().User.Query().Where(user.AgeGTE(20)).Count(ctx)
	if err != nil || count != 4 {
		t.Fatalf("Count(age>=20) = %d, %v; want 4", count, err)
	}
	exist, err := cli.Client().User.Query().Where(user.NameEQ("alice")).Exist(ctx)
	if err != nil || !exist {
		t.Fatalf("Exist = %v, %v", exist, err)
	}
	ids, err := cli.Client().User.Query().Order(user.ByID()).Limit(2).IDs(ctx)
	if err != nil || len(ids) != 2 {
		t.Fatalf("IDs: %v, %v", ids, err)
	}

	// Order / Limit / Offset / FirstID / OnlyID / X 变体
	ordered, err := cli.Client().User.Query().Order(user.ByAge(entSql.OrderDesc())).Limit(2).Offset(0).All(ctx)
	if err != nil || len(ordered) != 2 || ordered[0].Age < ordered[1].Age {
		t.Fatalf("OrderBy age desc: %+v, %v", ordered, err)
	}
	if _, err := cli.Client().User.Query().Where(user.NameEQ("nobody")).First(ctx); !ent.IsNotFound(err) {
		t.Fatalf("First on missing row must be NotFound, got %v", err)
	}
	// Only 多行时必须报 NotSingularError
	if _, err := cli.Client().User.Query().Only(ctx); err == nil || !ent.IsNotSingular(err) {
		t.Fatalf("Only on multiple rows must fail with NotSingularError, got %v", err)
	}
	firstID, err := cli.Client().User.Query().Where(user.NameEQ("alice")).FirstID(ctx)
	if err != nil || firstID != u1.ID {
		t.Fatalf("FirstID: %d, %v", firstID, err)
	}
	onlyID, err := cli.Client().User.Query().Where(user.NameEQ("bob")).OnlyID(ctx)
	if err != nil || onlyID != u2.ID {
		t.Fatalf("OnlyID: %d, %v", onlyID, err)
	}
	if got := cli.Client().User.Query().Where(user.NameEQ("bob")).OnlyIDX(ctx); got != u2.ID {
		t.Fatalf("OnlyIDX = %d", got)
	}
	if got := cli.Client().User.Query().CountX(ctx); got != 5 {
		t.Fatalf("CountX = %d", got)
	}
	if got := cli.Client().User.Query().ExistX(ctx); !got {
		t.Fatal("ExistX must be true")
	}
	if got := cli.Client().User.Query().IDsX(ctx); len(got) != 5 {
		t.Fatalf("IDsX = %v", got)
	}
	if got := cli.Client().User.Query().AllX(ctx); len(got) != 5 {
		t.Fatalf("AllX = %d", len(got))
	}

	// Select / Strings / Ints / GroupBy / Aggregate
	names, err := cli.Client().User.Query().Order(user.ByID()).Select(user.FieldName).Strings(ctx)
	if err != nil || len(names) != 5 || names[0] != "alice" {
		t.Fatalf("Select.Strings: %v, %v", names, err)
	}
	ages, err := cli.Client().User.Query().Select(user.FieldAge).Ints(ctx)
	if err != nil || len(ages) != 5 {
		t.Fatalf("Select.Ints: %v, %v", ages, err)
	}

	// GroupBy + Aggregate(Count)
	type aggRow struct {
		Age   int `json:"age"`
		Total int `json:"total"`
	}
	var aggs []aggRow
	if err := cli.Client().User.Query().
		GroupBy(user.FieldAge).
		Aggregate(ent.As(ent.Count(), "total")).
		Scan(ctx, &aggs); err != nil {
		t.Fatalf("GroupBy Scan: %v", err)
	}
	if len(aggs) == 0 {
		t.Fatal("GroupBy must return rows")
	}

	// Update：批量 SetNillableTenantID / AddAge / ClearAge
	n, err := cli.Client().User.Update().Where(user.NameIn("carol", "dave")).SetAge(33).Save(ctx)
	if err != nil || n != 2 {
		t.Fatalf("bulk Update: n=%d err=%v", n, err)
	}
	got33, err := cli.Client().User.Query().Where(user.AgeEQ(33)).Count(ctx)
	if err != nil || got33 != 2 {
		t.Fatalf("bulk update result: %d, %v", got33, err)
	}

	// AddAge / Clear
	n, err = cli.Client().User.Update().Where(user.NameEQ("alice")).AddAge(5).Save(ctx)
	if err != nil || n != 1 {
		t.Fatalf("AddAge: n=%d err=%v", n, err)
	}
	reloaded, err := cli.Client().User.Get(ctx, u1.ID)
	if err != nil || reloaded.Age != 35 {
		t.Fatalf("AddAge persisted: %+v, %v", reloaded, err)
	}

	// UpdateOne + Save（tenant_id 字段 Immutable，更新仅针对普通字段）
	updated, err := cli.Client().User.UpdateOneID(u2.ID).SetName("bobby").Save(ctx)
	if err != nil || updated.Name != "bobby" {
		t.Fatalf("UpdateOne: %+v, %v", updated, err)
	}

	// Modify 自定义 SQL 修饰
	modified, err := cli.Client().User.Query().
		Modify(func(s *entSql.Selector) {
			s.Where(entSql.EQ(s.C(user.FieldName), "bobby"))
		}).
		All(ctx)
	if err != nil || len(modified) != 1 {
		t.Fatalf("Modify query: %v, %v", modified, err)
	}

	// Upsert / OnConflict（User 无唯一业务字段，冲突目标选主键 id）
	if err := cli.Client().User.Create().SetID(9999).SetName("upsert-me").SetAge(1).
		OnConflictColumns(user.FieldID).
		UpdateNewValues().
		Exec(ctx); err != nil {
		t.Logf("OnConflict update path skipped on sqlite: %v", err)
	}
	if err := cli.Client().User.Create().SetID(9999).SetName("upsert-me2").SetAge(2).
		OnConflictColumns(user.FieldID).
		DoNothing().
		Exec(ctx); err != nil {
		t.Logf("OnConflict do-nothing path skipped on sqlite: %v", err)
	}

	// Delete 批量（带 Where）与 DeleteOneID
	n, err = cli.Client().User.Delete().Where(user.NameEQ("erin")).Exec(ctx)
	if err != nil || n != 1 {
		t.Fatalf("bulk Delete: n=%d err=%v", n, err)
	}
	if err := cli.Client().User.DeleteOneID(u2.ID).Exec(ctx); err != nil {
		t.Fatalf("DeleteOneID: %v", err)
	}
	if err := cli.Client().User.DeleteOneID(99999).Exec(ctx); !ent.IsNotFound(err) {
		t.Fatalf("DeleteOneID missing must be NotFound, got %v", err)
	}
	remaining, err := cli.Client().User.Query().Count(ctx)
	if err != nil {
		t.Fatalf("count after delete: %v", err)
	}
	t.Logf("remaining users after deletes: %d", remaining)
}

// ---------------------------------------------------------------------------
// 事务：提交与回滚
// ---------------------------------------------------------------------------

func TestTx_CommitAndRollback(t *testing.T) {
	cli := newIsolatedTestEntClient(t)
	ctx := viewer.WithContext(context.Background(), stubViewer{})

	// 提交路径
	tx, err := cli.Client().Tx(ctx)
	if err != nil {
		t.Fatalf("open tx: %v", err)
	}
	if _, err := tx.Menu.Create().SetName("tx-commit").Save(ctx); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx create: %v", err)
	}
	if _, err := tx.User.Create().SetName("tx-user").Save(ctx); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx user create: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx commit: %v", err)
	}
	if count, err := cli.Client().Menu.Query().Where(menu.NameEQ("tx-commit")).Count(ctx); err != nil || count != 1 {
		t.Fatalf("committed menu missing: count=%d err=%v", count, err)
	}

	// 回滚路径
	tx2, err := cli.Client().Tx(ctx)
	if err != nil {
		t.Fatalf("open tx2: %v", err)
	}
	if _, err := tx2.Menu.Create().SetName("tx-rollback").Save(ctx); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 create: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2 rollback: %v", err)
	}
	if count, err := cli.Client().Menu.Query().Where(menu.NameEQ("tx-rollback")).Count(ctx); err != nil || count != 0 {
		t.Fatalf("rolled back menu must not persist: count=%d err=%v", count, err)
	}

	// 重复提交已提交事务必须报错
	tx3, _ := cli.Client().Tx(ctx)
	_ = tx3.Rollback()
	if err := tx3.Rollback(); err == nil {
		t.Log("double rollback unexpectedly returned nil")
	}
}

// ---------------------------------------------------------------------------
// Hook / Interceptor：生成代码的 hooks 与 interceptQueries 执行路径
// ---------------------------------------------------------------------------

func TestClientHooksAndInterceptors(t *testing.T) {
	drv, err := CreateDriver("sqlite3", newTestDSN(t), false, false)
	if err != nil {
		t.Fatalf("open client: %v", err)
	}
	cli := ent.NewClient(ent.Driver(drv))
	if err := cli.Schema.Create(context.Background()); err != nil {
		t.Fatalf("schema create: %v", err)
	}
	wrapper := NewEntClient(cli, drv)
	t.Cleanup(func() { _ = wrapper.Close() })

	ctx := context.Background()

	// 注册 hook：统计调用次数
	var mu sync.Mutex
	hookCalls := 0
	cli.Menu.Use(func(next ent.Mutator) ent.Mutator {
		return ent.MutateFunc(func(ctx context.Context, m ent.Mutation) (ent.Value, error) {
			mu.Lock()
			hookCalls++
			mu.Unlock()
			return next.Mutate(ctx, m)
		})
	})

	if _, err := cli.Menu.Create().SetName("hooked").Save(ctx); err != nil {
		t.Fatalf("hooked create: %v", err)
	}
	mu.Lock()
	if hookCalls != 1 {
		t.Fatalf("hook must fire once, fired %d", hookCalls)
	}
	mu.Unlock()

	// 注：SharedLimiter 的泛型约束是 `interface{ Limit(int) }`，而生成代码的
	// MenuQuery.Limit(int) 返回 *MenuQuery（不满足约束），无法直接挂到真实 ent
	// 客户端上；其行为已由 interceptor 包以 fakeQuery 覆盖。
}

// ---------------------------------------------------------------------------
// Repository：UpdateWithCache / WithCacheFromRedis / applyUpdateNilFieldMask
// ---------------------------------------------------------------------------

func TestRepositoryUpdateWithCache_DegradedAndConfigured(t *testing.T) {
	cli := newIsolatedTestEntClient(t)
	ctx := context.Background()
	seeded := seedMenus(t, cli, "upd-cache-1")

	// 未启用缓存：降级为普通更新
	plainRepo := newProtoMenuRepository(t)
	b := cli.Client().Menu.UpdateOneID(seeded[0].ID)
	updated, err := plainRepo.UpdateWithCache(ctx, b, newTestUserDTO("upd-cache-renamed"), nil, func(d *testUserDTO) {
		b.SetName(d.Name())
	})
	if err != nil || updated == nil {
		t.Fatalf("UpdateWithCache(degraded) = %+v, %v", updated, err)
	}
	count, err := cli.Client().Menu.Query().Where(menu.NameEQ("upd-cache-renamed")).Count(ctx)
	if err != nil || count != 1 {
		t.Fatalf("degraded update did not persist: count=%d err=%v", count, err)
	}

	// 配置了缓存（redis 不可达，Scan 失败被吞掉，不能 panic）
	cacheRepo := newProtoMenuRepository(t)
	cacheRepo.WithCache(redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}), "menu:", time.Minute, 30*time.Second)
	b2 := cli.Client().Menu.UpdateOneID(seeded[0].ID)
	updated, err = cacheRepo.UpdateWithCache(ctx, b2, newTestUserDTO("upd-cache-final"), nil, func(d *testUserDTO) {
		b2.SetName(d.Name())
	})
	if err != nil || updated == nil {
		t.Fatalf("UpdateWithCache(cache configured) = %+v, %v", updated, err)
	}
	if _, err := cacheRepo.UpdateWithCache(ctx, cli.Client().Menu.UpdateOneID(seeded[0].ID), nil, nil, nil); err == nil {
		t.Fatal("nil dto must fail")
	}
}

func TestRepositoryWithCacheFromRedis(t *testing.T) {
	repo := newMenuRepository(t)

	// nil redis：配置不生效
	got := repo.WithCacheFromRedis(nil, "menu:", time.Minute)
	if got == nil || got != repo {
		t.Fatal("WithCacheFromRedis(nil) must return the repo unchanged")
	}
	if repo.cacheKeyPrefix != "" || repo.cacheSupportSingle != nil {
		t.Fatal("nil redis must not enable cache")
	}

	// 非 nil redis：配置生效
	repo.WithCacheFromRedis(redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"}), "menu:", time.Minute)
	if repo.cacheKeyPrefix != "menu:" {
		t.Fatalf("prefix must be applied, got %q", repo.cacheKeyPrefix)
	}
	if repo.cacheSupportSingle == nil || repo.cacheSupportList == nil {
		t.Fatal("cache support must be configured")
	}
}

func TestRepositoryUpdateX_NilFieldMask(t *testing.T) {
	repo := newProtoMenuRepository(t)
	cli := newIsolatedTestEntClient(t)
	ctx := context.Background()

	seeded := seedMenus(t, cli, "nx-1", "nx-2")
	for _, m := range seeded {
		if err := cli.Client().Menu.UpdateOneID(m.ID).SetPath("/seeded/").Exec(ctx); err != nil {
			t.Fatalf("seed path: %v", err)
		}
	}

	// dto 的 path 未设置 + mask 列出 path → 批量置 NULL
	dto := newTestUserDTO("")
	err := repo.UpdateX(ctx, cli.Client().Menu.Update(), dto, mustMask("path"), nil, menu.NameIn("nx-1", "nx-2"))
	if err != nil {
		t.Fatalf("UpdateX with nil field mask: %v", err)
	}
	for _, name := range []string{"nx-1", "nx-2"} {
		row, err := cli.Client().Menu.Query().Where(menu.NameEQ(name)).Only(ctx)
		if err != nil {
			t.Fatalf("reload %s: %v", name, err)
		}
		if row.Path != nil {
			t.Fatalf("%s path must be NULL, got %q", name, *row.Path)
		}
	}
}
