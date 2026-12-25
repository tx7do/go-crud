package rule

import (
	"context"
	"testing"

	"entgo.io/ent/entql"
	"entgo.io/ent/privacy"

	"github.com/tx7do/go-crud/viewer"
)

type spyFilter struct {
	predicates []entql.P
}

func (f *spyFilter) Where(p entql.P) {
	f.predicates = append(f.predicates, p)
}

func TestSystemRules_OwnerOnlyAndSoftDelete(t *testing.T) {
	// missing viewer -> error
	if err := OwnerOnlyRule(context.Background(), &spyFilter{}); err == nil {
		t.Fatal("OwnerOnlyRule should deny missing viewer")
	}
	if err := SoftDeleteRule(context.Background(), &spyFilter{}); err == nil {
		t.Fatal("SoftDeleteRule should deny missing viewer")
	}

	// platform / system pass-through
	platCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 0, 0, "", nil))
	sysCtx := viewer.WithSystemContext(context.Background())
	for _, ctx := range []context.Context{platCtx, sysCtx} {
		sf := &spyFilter{}
		if err := OwnerOnlyRule(ctx, sf); err != nil || len(sf.predicates) != 0 {
			t.Fatalf("OwnerOnlyRule platform/system err=%v preds=%d", err, len(sf.predicates))
		}
		if err := SoftDeleteRule(ctx, sf); err != nil || len(sf.predicates) != 0 {
			t.Fatalf("SoftDeleteRule platform/system err=%v preds=%d", err, len(sf.predicates))
		}
	}

	// tenant user injects predicate
	tenCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(7, 42, 0, "", nil))
	sfOwner := &spyFilter{}
	if err := OwnerOnlyRule(tenCtx, sfOwner); err != nil || len(sfOwner.predicates) != 1 {
		t.Fatalf("OwnerOnlyRule tenant err=%v preds=%d", err, len(sfOwner.predicates))
	}
	sfSoft := &spyFilter{}
	if err := SoftDeleteRule(tenCtx, sfSoft); err != nil || len(sfSoft.predicates) != 1 {
		t.Fatalf("SoftDeleteRule tenant err=%v preds=%d", err, len(sfSoft.predicates))
	}
}

func TestSystemRules_PermissionRule(t *testing.T) {
	// missing viewer -> deny
	if err := PermissionRule(context.Background(), &spyFilter{}); err == nil {
		t.Fatal("PermissionRule should deny missing viewer")
	}

	// platform pass-through
	platCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 0, 0, "", nil))
	if err := PermissionRule(platCtx, &spyFilter{}); err != nil {
		t.Fatalf("platform err: %v", err)
	}

	// empty scopes -> deny
	noScopeCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", nil))
	if err := PermissionRule(noScopeCtx, &spyFilter{}); err == nil {
		t.Fatal("empty data scope should deny")
	}

	// ScopeTypeAll -> pass-through
	allCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", []viewer.DataScope{{ScopeType: viewer.ScopeTypeAll}}))
	sfAll := &spyFilter{}
	if err := PermissionRule(allCtx, sfAll); err != nil || len(sfAll.predicates) != 0 {
		t.Fatalf("ScopeTypeAll err=%v preds=%d", err, len(sfAll.predicates))
	}

	// ScopeTypeNone -> deny
	noneCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", []viewer.DataScope{{ScopeType: viewer.ScopeTypeNone}}))
	if err := PermissionRule(noneCtx, &spyFilter{}); err == nil {
		t.Fatal("ScopeTypeNone should deny")
	}

	// SELF + UNIT + USER -> single OR predicate
	multiCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", []viewer.DataScope{
		{ScopeType: viewer.ScopeTypeSelf},
		{ScopeType: viewer.ScopeTypeUnit, TargetIDs: []int64{2, 3}},
		{ScopeType: viewer.ScopeTypeUser, TargetIDs: []int64{9}},
	}))
	sfMulti := &spyFilter{}
	if err := PermissionRule(multiCtx, sfMulti); err != nil || len(sfMulti.predicates) != 1 {
		t.Fatalf("multi scope err=%v preds=%d", err, len(sfMulti.predicates))
	}

	// unknown scope only -> deny
	unknownCtx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", []viewer.DataScope{{ScopeType: "UNKNOWN"}}))
	if err := PermissionRule(unknownCtx, &spyFilter{}); err == nil {
		t.Fatal("unknown-only scope should deny")
	}
}

func TestDenyIfNoViewerAndGetClientFromMutation(t *testing.T) {
	r := DenyIfNoViewer()
	if err := r.EvalQuery(context.Background(), nil); err == nil {
		t.Fatal("DenyIfNoViewer should deny missing viewer")
	}
	ctx := viewer.WithContext(context.Background(), viewer.NewUserContext(1, 10, 0, "", nil))
	if err := r.EvalQuery(ctx, nil); err != privacy.Skip {
		t.Fatalf("DenyIfNoViewer with viewer = %v, want privacy.Skip", err)
	}

	if cli, ok := GetClientFromMutation(nil); ok || cli != nil {
		t.Fatalf("GetClientFromMutation(nil) = (%v, %v), want (nil, false)", cli, ok)
	}
}
