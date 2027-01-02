package rule

import (
	"context"
	"errors"
	"testing"

	"entgo.io/ent"
	"entgo.io/ent/dialect/sql"

	"github.com/tx7do/go-crud/viewer"
)

// ---------------------------------------------------------------------------
// fake mutation：仅实现 ent.Mutation 必需方法，可选能力通过包装类型挂载，
// 以便覆盖“缺 SetTenantID / 缺 WhereP / 缺 OldTenantID”等分支
// ---------------------------------------------------------------------------

type baseFakeMutation struct {
	op      ent.Op
	typ     string
	fields  map[string]ent.Value
	cleared map[string]bool
}

func newBaseFakeMutation(op ent.Op) *baseFakeMutation {
	return &baseFakeMutation{
		op:      op,
		typ:     "FakeTenant",
		fields:  map[string]ent.Value{},
		cleared: map[string]bool{},
	}
}

func (m *baseFakeMutation) Op() ent.Op                       { return m.op }
func (m *baseFakeMutation) Type() string                     { return m.typ }
func (m *baseFakeMutation) Fields() []string                 { return nil }
func (m *baseFakeMutation) Field(n string) (ent.Value, bool) { v, ok := m.fields[n]; return v, ok }
func (m *baseFakeMutation) SetField(n string, v ent.Value) error {
	m.fields[n] = v
	return nil
}
func (m *baseFakeMutation) AddedFields() []string               { return nil }
func (m *baseFakeMutation) AddedField(string) (ent.Value, bool) { return nil, false }
func (m *baseFakeMutation) AddField(string, ent.Value) error    { return nil }
func (m *baseFakeMutation) ClearedFields() []string             { return nil }
func (m *baseFakeMutation) FieldCleared(n string) bool          { return m.cleared[n] }
func (m *baseFakeMutation) ClearField(string) error             { return nil }
func (m *baseFakeMutation) ResetField(string) error             { return nil }
func (m *baseFakeMutation) AddedEdges() []string                { return nil }
func (m *baseFakeMutation) AddedIDs(string) []ent.Value         { return nil }
func (m *baseFakeMutation) RemovedEdges() []string              { return nil }
func (m *baseFakeMutation) RemovedIDs(string) []ent.Value       { return nil }
func (m *baseFakeMutation) ClearedEdges() []string              { return nil }
func (m *baseFakeMutation) EdgeCleared(string) bool             { return false }
func (m *baseFakeMutation) ClearEdge(string) error              { return nil }
func (m *baseFakeMutation) ResetEdge(string) error              { return nil }
func (m *baseFakeMutation) OldField(context.Context, string) (ent.Value, error) {
	return nil, errors.New("not supported")
}

// tenantViewerCtx / platformFakeCtx / systemFakeCtx 本文件专属的上下文构造
// （tenant_mutation_test.go 的 helper 位于 rule_test 外部包，不可复用）
func tenantViewerCtx(tid int64) context.Context {
	return viewer.WithContext(context.Background(), &stubQueryViewer{tid: tid})
}

func platformFakeCtx() context.Context {
	return viewer.WithContext(context.Background(), &stubQueryViewer{platform: true})
}

func systemFakeCtx() context.Context {
	return viewer.WithContext(context.Background(), &stubQueryViewer{system: true})
}

// fakeMutationOnlyWhereP 仅挂载 WhereP（无 SetTenantID / OldTenantID）
type fakeMutationOnlyWhereP struct{ *baseFakeMutation }

func (m *fakeMutationOnlyWhereP) WhereP(ps ...func(*sql.Selector)) {}

// fakeMutationWherePAndOld 挂载 WhereP + OldTenantID
type fakeMutationWherePAndOld struct {
	*baseFakeMutation
	oldTenantIDFn func(context.Context) (*uint32, error)
}

func (m *fakeMutationWherePAndOld) WhereP(ps ...func(*sql.Selector)) {}

func (m *fakeMutationWherePAndOld) OldTenantID(ctx context.Context) (*uint32, error) {
	if m.oldTenantIDFn != nil {
		return m.oldTenantIDFn(ctx)
	}
	return nil, errors.New("old value not supported")
}

// fakeMutationTypedSetTenant 挂载强类型 SetTenantID（Create 分支）
type fakeMutationTypedSetTenant struct{ *baseFakeMutation }

func (m *fakeMutationTypedSetTenant) SetTenantID(v uint32) { m.fields["tenant_id"] = v }

// permissionViewer 用于 LimitFieldAccessRule 的权限开关
type permissionViewer struct {
	stubQueryViewer
	perms map[string]bool
}

func (p *permissionViewer) HasPermission(action, resource string) bool {
	return p.perms[action+":"+resource]
}

// ---------------------------------------------------------------------------
// TenantPrivacy.EvalQuery：全分支
// ---------------------------------------------------------------------------

func TestTenantPrivacy_EvalQuery_Branches(t *testing.T) {
	r := TenantPrivacy[uint32]{}

	// 缺身份 fail-closed
	if err := r.EvalQuery(context.Background(), &stubUpdateBuilder{}); err == nil {
		t.Fatal("missing viewer must be denied")
	}

	// 平台/系统放行
	for name, ctx := range map[string]context.Context{
		"platform": platformFakeCtx(),
		"system":   systemFakeCtx(),
	} {
		if err := r.EvalQuery(ctx, &stubUpdateBuilder{}); err != nil {
			t.Fatalf("%s context must bypass, got %v", name, err)
		}
	}

	// 租户视图：注入谓词（Where 被调用）
	b := &stubUpdateBuilder{}
	if err := r.EvalQuery(tenantViewerCtx(7), b); err != nil {
		t.Fatalf("tenant query inject: %v", err)
	}
	if !b.whereCalled || b.pred == nil {
		t.Fatal("tenant query must inject predicate via Where")
	}

	// 租户视图：query 无可用 Where → fail-closed 报错
	if err := r.EvalQuery(tenantViewerCtx(7), struct{}{}); err == nil {
		t.Fatal("query without Where must fail-closed")
	}

	// injectTenantWhere 签名不符 → fail-closed
	if err := r.EvalQuery(tenantViewerCtx(7), &badSigBuilder{}); err == nil {
		t.Fatal("bad Where signature must fail-closed")
	}
}

// ---------------------------------------------------------------------------
// TenantPrivacy.EvalMutation：Create 的强类型 / 反射兜底
// ---------------------------------------------------------------------------

func TestTenantPrivacy_EvalMutation_CreateBranches(t *testing.T) {
	r := TenantPrivacy[uint32]{}

	// 缺身份
	if err := r.EvalMutation(context.Background(), newBaseFakeMutation(ent.OpCreate)); err == nil {
		t.Fatal("missing viewer must be denied")
	}

	// 平台视图 + 未设置 tenant_id：按管理员逻辑放行
	if err := r.EvalMutation(platformFakeCtx(), newBaseFakeMutation(ent.OpCreate)); err != nil {
		t.Fatalf("platform create without tenant_id: %v", err)
	}

	// 平台视图 + 显式设置 tenant_id：尊重管理员选择
	mAdmin := newBaseFakeMutation(ent.OpCreate)
	mAdmin.fields["tenant_id"] = uint32(99)
	if err := r.EvalMutation(platformFakeCtx(), mAdmin); err != nil {
		t.Fatalf("platform create with tenant_id: %v", err)
	}

	// 系统视图同平台
	if err := r.EvalMutation(systemFakeCtx(), newBaseFakeMutation(ent.OpCreate)); err != nil {
		t.Fatalf("system create: %v", err)
	}

	// 普通租户用户：强类型 SetTenantID 注入
	typed := &fakeMutationTypedSetTenant{newBaseFakeMutation(ent.OpCreate)}
	if err := r.EvalMutation(tenantViewerCtx(7), typed); err != nil {
		t.Fatalf("typed create: %v", err)
	}
	if v, ok := typed.fields["tenant_id"].(uint32); !ok || v != 7 {
		t.Fatalf("SetTenantID must force tenant 7, got %v", typed.fields["tenant_id"])
	}

	// 普通租户用户：SetField 反射兜底（无 SetTenantID 方法）
	reflected := newBaseFakeMutation(ent.OpCreate)
	if err := r.EvalMutation(tenantViewerCtx(7), reflected); err != nil {
		t.Fatalf("reflect create: %v", err)
	}
	if v, ok := reflected.fields["tenant_id"].(uint32); !ok || v != 7 {
		t.Fatalf("SetField must inject tenant 7, got %v", reflected.fields["tenant_id"])
	}
}

// ---------------------------------------------------------------------------
// TenantPrivacy.EvalMutation：非 Create 的行级谓词与 tenant_id 守卫
// ---------------------------------------------------------------------------

func TestTenantPrivacy_EvalMutation_UpdateBranches(t *testing.T) {
	r := TenantPrivacy[uint32]{}

	// 平台视图放行（无需 WhereP）
	if err := r.EvalMutation(platformFakeCtx(), newBaseFakeMutation(ent.OpUpdate)); err != nil {
		t.Fatalf("platform update: %v", err)
	}
	if err := r.EvalMutation(systemFakeCtx(), newBaseFakeMutation(ent.OpDelete)); err != nil {
		t.Fatalf("system delete: %v", err)
	}

	// 带 WhereP 的租户视图：注入谓词成功
	wp := &fakeMutationOnlyWhereP{newBaseFakeMutation(ent.OpUpdate)}
	if err := r.EvalMutation(tenantViewerCtx(7), wp); err != nil {
		t.Fatalf("whereP update: %v", err)
	}

	// tenant_id 冗余设置（旧行=新值=访问者）→ 放行
	ok := &fakeMutationWherePAndOld{baseFakeMutation: newBaseFakeMutation(ent.OpUpdate)}
	ok.oldTenantIDFn = func(context.Context) (*uint32, error) { v := uint32(7); return &v, nil }
	ok.fields["tenant_id"] = uint32(7)
	if err := r.EvalMutation(tenantViewerCtx(7), ok); err != nil {
		t.Fatalf("redundant tenant set must be allowed, got %v", err)
	}

	// tenant_id 改租户 → 拒绝
	cross := &fakeMutationWherePAndOld{baseFakeMutation: newBaseFakeMutation(ent.OpUpdate)}
	cross.oldTenantIDFn = func(context.Context) (*uint32, error) { v := uint32(7); return &v, nil }
	cross.fields["tenant_id"] = uint32(9)
	if err := r.EvalMutation(tenantViewerCtx(7), cross); err == nil {
		t.Fatal("cross-tenant tenant_id change must be denied")
	}

	// 旧行为 NULL → 拒绝
	nilOld := &fakeMutationWherePAndOld{baseFakeMutation: newBaseFakeMutation(ent.OpUpdate)}
	nilOld.oldTenantIDFn = func(context.Context) (*uint32, error) { return nil, nil }
	nilOld.fields["tenant_id"] = uint32(7)
	if err := r.EvalMutation(tenantViewerCtx(7), nilOld); err == nil {
		t.Fatal("setting tenant_id from NULL old value must be denied")
	}

	// OldTenantID 查询失败 → 拒绝
	errOld := &fakeMutationWherePAndOld{baseFakeMutation: newBaseFakeMutation(ent.OpUpdate)}
	errOld.oldTenantIDFn = func(context.Context) (*uint32, error) { return nil, errors.New("db down") }
	errOld.fields["tenant_id"] = uint32(7)
	if err := r.EvalMutation(tenantViewerCtx(7), errOld); err == nil {
		t.Fatal("failed old-value lookup must be denied")
	}

	// 缺 OldTenantID 方法（仅有 WhereP）→ 拒绝
	noOld := &fakeMutationOnlyWhereP{newBaseFakeMutation(ent.OpUpdate)}
	noOld.fields["tenant_id"] = uint32(7)
	if err := r.EvalMutation(tenantViewerCtx(7), noOld); err == nil {
		t.Fatal("missing OldTenantID support must be denied")
	}
}

// ---------------------------------------------------------------------------
// system.go：DenyFieldsMutationRule / LimitFieldAccessRule
// ---------------------------------------------------------------------------

func TestDenyFieldsMutationRule(t *testing.T) {
	tenantCtx := tenantViewerCtx(7)

	// 缺身份
	if err := DenyFieldsMutationRule(context.Background(), newBaseFakeMutation(ent.OpUpdate), "name"); err == nil {
		t.Fatal("missing viewer must be denied")
	}

	// 平台 / 系统放行（即使字段被设置）
	set := newBaseFakeMutation(ent.OpUpdate)
	set.fields["name"] = "x"
	if err := DenyFieldsMutationRule(platformFakeCtx(), set, "name"); err != nil {
		t.Fatalf("platform must bypass, got %v", err)
	}
	if err := DenyFieldsMutationRule(systemFakeCtx(), set, "name"); err != nil {
		t.Fatalf("system must bypass, got %v", err)
	}

	// 字段被 Set → 拒绝
	if err := DenyFieldsMutationRule(tenantCtx, set, "name"); err == nil {
		t.Fatal("set protected field must be denied")
	}

	// 字段被 Clear → 拒绝
	cleared := newBaseFakeMutation(ent.OpUpdate)
	cleared.cleared["name"] = true
	if err := DenyFieldsMutationRule(tenantCtx, cleared, "name"); err == nil {
		t.Fatal("cleared protected field must be denied")
	}

	// 字段未触碰 → 放行
	if err := DenyFieldsMutationRule(tenantCtx, newBaseFakeMutation(ent.OpUpdate), "name"); err != nil {
		t.Fatalf("untouched field must pass, got %v", err)
	}
}

func TestLimitFieldAccessRule(t *testing.T) {
	tenantCtx := tenantViewerCtx(7)

	// 缺身份
	if err := LimitFieldAccessRule(context.Background(), newBaseFakeMutation(ent.OpUpdate), "age", "update:age"); err == nil {
		t.Fatal("missing viewer must be denied")
	}

	// 平台放行
	if err := LimitFieldAccessRule(platformFakeCtx(), newBaseFakeMutation(ent.OpUpdate), "age", "update:age"); err != nil {
		t.Fatalf("platform must bypass, got %v", err)
	}

	// 无权限 + 字段被 Set → 拒绝
	set := newBaseFakeMutation(ent.OpUpdate)
	set.fields["age"] = uint32(1)
	if err := LimitFieldAccessRule(tenantCtx, set, "age", "update:age"); err == nil {
		t.Fatal("no permission + set field must be denied")
	}

	// 无权限 + 字段被 Clear → 拒绝
	cleared := newBaseFakeMutation(ent.OpUpdate)
	cleared.cleared["age"] = true
	if err := LimitFieldAccessRule(tenantCtx, cleared, "age", "update:age"); err == nil {
		t.Fatal("no permission + cleared field must be denied")
	}

	// 无权限 + 未触碰 → 放行
	if err := LimitFieldAccessRule(tenantCtx, newBaseFakeMutation(ent.OpUpdate), "age", "update:age"); err != nil {
		t.Fatalf("untouched field must pass, got %v", err)
	}

	// 有权限 → 放行：LimitFieldAccessRule 调 HasPermission(requiredPermission, m.Type())，
	// stub 按 action+":"+resource 拼 key，因此 requiredPermission 传动作 "update"
	grantedCtx := viewer.WithContext(context.Background(), &permissionViewer{
		stubQueryViewer: stubQueryViewer{tid: 7},
		perms:           map[string]bool{"update:FakeTenant": true},
	})
	if err := LimitFieldAccessRule(grantedCtx, set, "age", "update"); err != nil {
		t.Fatalf("granted permission must pass, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// utils.go：GetClientFromMutation 全分支
// ---------------------------------------------------------------------------

type noClientMutation struct{ *baseFakeMutation }

type clientNoResultMutation struct{ *baseFakeMutation }

func (m *clientNoResultMutation) Client() {}

type clientWithArgMutation struct{ *baseFakeMutation }

func (m *clientWithArgMutation) Client(int) {}

type clientOneResultMutation struct{ *baseFakeMutation }

func (m *clientOneResultMutation) Client() any { return "client" }

type clientTwoResultsMutation struct{ *baseFakeMutation }

func (m *clientTwoResultsMutation) Client() (any, error) { return "client", nil }

type clientErrMutation struct{ *baseFakeMutation }

func (m *clientErrMutation) Client() (any, error) { return nil, errors.New("no client") }

type clientNonErrorMutation struct{ *baseFakeMutation }

func (m *clientNonErrorMutation) Client() (any, string) { return "client", "extra" }

func TestGetClientFromMutation(t *testing.T) {
	if c, ok := GetClientFromMutation(nil); ok || c != nil {
		t.Fatal("nil mutation must fail")
	}

	if _, ok := GetClientFromMutation(&noClientMutation{newBaseFakeMutation(ent.OpCreate)}); ok {
		t.Fatal("mutation without Client must fail")
	}
	if _, ok := GetClientFromMutation(&clientNoResultMutation{newBaseFakeMutation(ent.OpCreate)}); ok {
		t.Fatal("Client with no results must fail")
	}
	if _, ok := GetClientFromMutation(&clientWithArgMutation{newBaseFakeMutation(ent.OpCreate)}); ok {
		t.Fatal("Client with arguments must fail")
	}
	if c, ok := GetClientFromMutation(&clientOneResultMutation{newBaseFakeMutation(ent.OpCreate)}); !ok || c != "client" {
		t.Fatalf("single result must succeed, got (%v, %v)", c, ok)
	}
	if c, ok := GetClientFromMutation(&clientTwoResultsMutation{newBaseFakeMutation(ent.OpCreate)}); !ok || c != "client" {
		t.Fatalf("(value, nil error) must succeed, got (%v, %v)", c, ok)
	}
	if _, ok := GetClientFromMutation(&clientErrMutation{newBaseFakeMutation(ent.OpCreate)}); ok {
		t.Fatal("(nil, error) must fail")
	}
	if _, ok := GetClientFromMutation(&clientNonErrorMutation{newBaseFakeMutation(ent.OpCreate)}); ok {
		t.Fatal("(value, non-error) must fail")
	}
}

// ---------------------------------------------------------------------------
// tenant.go：injectTenantWhereReflect 的 MakeFunc 兜底分支与 nil 短路
// ---------------------------------------------------------------------------

// oddPredBuilder 的 Where 接受带两个参数的谓词类型：原生 func(*sql.Selector)
// 与目标类型不可转换 → 走 reflect.MakeFunc 兜底生成目标签名。
type oddPredBuilder struct{ injected bool }

func (o *oddPredBuilder) Where(ps ...func(*sql.Selector, string)) *oddPredBuilder {
	if len(ps) > 0 {
		o.injected = true
	}
	return o
}
func (o *oddPredBuilder) GetTenantID() *int64 { return nil }
func (o *oddPredBuilder) SetTenantID(int64)   {}

func TestInjectTenantWhereReflect_MakeFuncFallback(t *testing.T) {
	ctx := viewer.WithContext(context.Background(), &stubQueryViewer{tid: 7})
	b := &oddPredBuilder{}
	if err := InjectTenantWhereIntoBuilder[oddPredBuilder](ctx, b); err != nil {
		t.Fatalf("MakeFunc fallback inject: %v", err)
	}
	if !b.injected {
		t.Fatal("predicate must be injected via MakeFunc-created function")
	}
}

func TestInjectTenantWhereReflect_NilBuilder(t *testing.T) {
	ctx := viewer.WithContext(context.Background(), &stubQueryViewer{tid: 7})
	if err := InjectTenantWhereIntoBuilder[oddPredBuilder](ctx, nil); err != nil {
		t.Fatalf("nil builder must be a no-op, got %v", err)
	}
}
