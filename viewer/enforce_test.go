package viewer

import (
	"context"
	"errors"
	"testing"
)

type testScopedEntity struct {
	TenantID *int64
}

func (e *testScopedEntity) GetTenantID() *int64 { return e.TenantID }
func (e *testScopedEntity) SetTenantID(tid int64) {
	v := tid
	e.TenantID = &v
}

type testUnscopedEntity struct {
	Name string
}

func TestFromContext_NilAndTypedNil(t *testing.T) {
	// 回归测试：FromContext(nil) 不应 panic
	//nolint:staticcheck // intentional nil context test
	if vc, ok := FromContext(nil); ok || vc != nil {
		t.Fatalf("FromContext(nil) = (%v, %v), want (nil, false)", vc, ok)
	}

	ctxWithNil := WithContext(context.Background(), nil)
	if vc, ok := FromContext(ctxWithNil); ok || vc != nil {
		t.Fatalf("FromContext(nil viewer) = (%v, %v), want (nil, false)", vc, ok)
	}
}

func TestMustFromContext_AndNoop(t *testing.T) {
	//nolint:staticcheck // intentional nil context test
	n := MustFromContext(nil)
	if n.UserID() != 0 || n.TenantID() != 0 || n.OrgUnitID() != 0 ||
		n.Permissions() != nil || n.Roles() != nil || n.DataScope() != nil ||
		n.TraceID() != "" || n.HasPermission("a", "b") ||
		n.IsPlatformContext() || n.IsTenantContext() || n.IsSystemContext() || n.ShouldAudit() {
		t.Fatal("noop context returned unexpected non-zero/true value")
	}

	n2 := MustFromContext(context.Background())
	if n2 == nil || n2.IsPlatformContext() || n2.IsSystemContext() {
		t.Fatal("MustFromContext(empty) should return noop context")
	}

	u := NewUserContext(1, 2, 3, "t", nil)
	ctx := WithContext(context.Background(), u)
	if got := MustFromContext(ctx); got.UserID() != 1 || got.TenantID() != 2 {
		t.Fatalf("MustFromContext returned wrong user: uid=%d tid=%d", got.UserID(), got.TenantID())
	}
}

func TestEnforceTenant(t *testing.T) {
	// nil ctx -> fail-closed
	//nolint:staticcheck // intentional nil context test
	if _, err := EnforceTenant(nil); !errors.Is(err, ErrMissingViewer) {
		t.Fatalf("EnforceTenant(nil) err = %v, want ErrMissingViewer", err)
	}

	// missing viewer -> fail-closed
	if _, err := EnforceTenant(context.Background()); !errors.Is(err, ErrMissingViewer) {
		t.Fatalf("EnforceTenant(empty) err = %v, want ErrMissingViewer", err)
	}

	// platform view -> pass-through
	platCtx := WithContext(context.Background(), NewUserContext(1, 0, 0, "", nil))
	dec, err := EnforceTenant(platCtx)
	if err != nil || dec.Enforce {
		t.Fatalf("platform view: dec=%+v err=%v, want enforce=false nil", dec, err)
	}

	// system view -> pass-through
	sysCtx := WithSystemContext(context.Background())
	dec, err = EnforceTenant(sysCtx)
	if err != nil || dec.Enforce {
		t.Fatalf("system view: dec=%+v err=%v, want enforce=false nil", dec, err)
	}

	// tenant view -> enforce
	tenCtx := WithContext(context.Background(), NewUserContext(1, 42, 0, "", nil))
	dec, err = EnforceTenant(tenCtx)
	if err != nil || !dec.Enforce || dec.TenantID != 42 {
		t.Fatalf("tenant view: dec=%+v err=%v, want enforce=true tid=42", dec, err)
	}
}

func TestIsTenantScopedType(t *testing.T) {
	if !IsTenantScopedType[testScopedEntity]() {
		t.Fatal("expected testScopedEntity to be tenant-scoped")
	}
	if IsTenantScopedType[testUnscopedEntity]() {
		t.Fatal("expected testUnscopedEntity not to be tenant-scoped")
	}
}

func TestEnforceOnScopedInstance(t *testing.T) {
	tenCtx := WithContext(context.Background(), NewUserContext(1, 99, 0, "", nil))
	platCtx := WithContext(context.Background(), NewUserContext(1, 0, 0, "", nil))

	// nil instance
	if err := EnforceOnScopedInstance[testScopedEntity](context.Background(), nil); err != nil {
		t.Fatalf("nil instance err = %v", err)
	}

	// unscoped instance
	if err := EnforceOnScopedInstance(context.Background(), &testUnscopedEntity{}); err != nil {
		t.Fatalf("unscoped instance err = %v", err)
	}

	// scoped instance missing viewer -> fail-closed
	if err := EnforceOnScopedInstance(context.Background(), &testScopedEntity{}); !errors.Is(err, ErrMissingViewer) {
		t.Fatalf("missing viewer err = %v, want ErrMissingViewer", err)
	}

	// platform view -> leave TenantID unchanged
	orig := int64(7)
	ent := &testScopedEntity{TenantID: &orig}
	if err := EnforceOnScopedInstance(platCtx, ent); err != nil {
		t.Fatalf("platform err = %v", err)
	}
	if ent.GetTenantID() == nil || *ent.GetTenantID() != 7 {
		t.Fatalf("platform should not overwrite TenantID, got %v", ent.GetTenantID())
	}

	// tenant view -> overwrite TenantID
	if err := EnforceOnScopedInstance(tenCtx, ent); err != nil {
		t.Fatalf("tenant err = %v", err)
	}
	if ent.GetTenantID() == nil || *ent.GetTenantID() != 99 {
		t.Fatalf("tenant should set TenantID=99, got %v", ent.GetTenantID())
	}
}

func TestEnforceOnScopedInstanceAny(t *testing.T) {
	tenCtx := WithContext(context.Background(), NewUserContext(1, 88, 0, "", nil))
	platCtx := WithContext(context.Background(), NewUserContext(1, 0, 0, "", nil))

	if err := EnforceOnScopedInstanceAny(context.Background(), nil); err != nil {
		t.Fatalf("nil err = %v", err)
	}
	if err := EnforceOnScopedInstanceAny(context.Background(), &testUnscopedEntity{}); err != nil {
		t.Fatalf("unscoped err = %v", err)
	}
	if err := EnforceOnScopedInstanceAny(context.Background(), &testScopedEntity{}); !errors.Is(err, ErrMissingViewer) {
		t.Fatalf("missing viewer err = %v, want ErrMissingViewer", err)
	}
	ent := &testScopedEntity{}
	if err := EnforceOnScopedInstanceAny(platCtx, ent); err != nil {
		t.Fatalf("platform err = %v", err)
	}
	if ent.GetTenantID() != nil {
		t.Fatalf("platform should not set TenantID, got %v", *ent.GetTenantID())
	}
	if err := EnforceOnScopedInstanceAny(tenCtx, ent); err != nil {
		t.Fatalf("tenant err = %v", err)
	}
	if ent.GetTenantID() == nil || *ent.GetTenantID() != 88 {
		t.Fatalf("tenant should set TenantID=88, got %v", ent.GetTenantID())
	}
}
