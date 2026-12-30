package nebula

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/nebula/mixin"
	"github.com/tx7do/go-crud/viewer"
)

type testEnforceViewer struct {
	tenantID int64
	platform bool
	system   bool
}

func (v testEnforceViewer) UserID() int64                  { return 0 }
func (v testEnforceViewer) TenantID() int64                { return v.tenantID }
func (v testEnforceViewer) OrgUnitID() int64               { return 0 }
func (v testEnforceViewer) Permissions() []string          { return nil }
func (v testEnforceViewer) Roles() []string                { return nil }
func (v testEnforceViewer) DataScope() []viewer.DataScope  { return nil }
func (v testEnforceViewer) TraceID() string                { return "" }
func (v testEnforceViewer) HasPermission(_, _ string) bool { return false }
func (v testEnforceViewer) IsPlatformContext() bool        { return v.platform }
func (v testEnforceViewer) IsTenantContext() bool          { return v.tenantID > 0 && !v.platform }
func (v testEnforceViewer) IsSystemContext() bool          { return v.system }
func (v testEnforceViewer) ShouldAudit() bool              { return false }

type scopedVertex struct {
	mixin.TenantID
	ID   string `json:"id"`
	Name string `json:"name"`
}

type unscopedVertex struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func tenantCtx(tid int64) context.Context {
	return viewer.WithContext(context.Background(), testEnforceViewer{tenantID: tid})
}

func platformCtx() context.Context {
	return viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
}

func TestInjectTenantProperty(t *testing.T) {
	props := map[string]any{"name": "a"}
	require.NoError(t, InjectTenantProperty[unscopedVertex](context.Background(), props))
	assert.NotContains(t, props, "tenant_id")

	err := InjectTenantProperty[scopedVertex](context.Background(), props)
	assert.Error(t, err) // fail-closed

	require.NoError(t, InjectTenantProperty[scopedVertex](platformCtx(), props))
	assert.NotContains(t, props, "tenant_id")

	props["tenant_id"] = int64(999)
	require.NoError(t, InjectTenantProperty[scopedVertex](tenantCtx(42), props))
	assert.Equal(t, int64(42), props["tenant_id"])
}

func TestInjectTenantSetAndWhereClause(t *testing.T) {
	clauses, err := InjectTenantSetClause[unscopedVertex](context.Background(), []string{"name = 'a'"})
	require.NoError(t, err)
	assert.Equal(t, []string{"name = 'a'"}, clauses)

	_, err = InjectTenantSetClause[scopedVertex](context.Background(), []string{"name = 'a'"})
	assert.Error(t, err)

	clauses, err = InjectTenantSetClause[scopedVertex](platformCtx(), []string{"name = 'a'"})
	require.NoError(t, err)
	assert.Equal(t, []string{"name = 'a'"}, clauses)

	clauses, err = InjectTenantSetClause[scopedVertex](tenantCtx(7), []string{"name = 'a'"})
	require.NoError(t, err)
	assert.Equal(t, []string{"name = 'a'", "tenant_id = 7"}, clauses)

	w, err := InjectTenantWhereClause[unscopedVertex](context.Background(), "name == 'a'")
	require.NoError(t, err)
	assert.Equal(t, "name == 'a'", w)

	_, err = InjectTenantWhereClause[scopedVertex](context.Background(), "name == 'a'")
	assert.Error(t, err)

	w, err = InjectTenantWhereClause[scopedVertex](tenantCtx(7), "")
	require.NoError(t, err)
	assert.Equal(t, "tenant_id == 7", w)

	w, err = InjectTenantWhereClause[scopedVertex](tenantCtx(7), "name == 'a'")
	require.NoError(t, err)
	assert.Equal(t, "(name == 'a') AND tenant_id == 7", w)

	w, err = InjectTenantWhereClause[scopedVertex](platformCtx(), "name == 'a'")
	require.NoError(t, err)
	assert.Equal(t, "name == 'a'", w)
}

func TestPropsTenantID(t *testing.T) {
	_, ok := propsTenantID(map[string]any{})
	assert.False(t, ok)
	_, ok = propsTenantID(map[string]any{"tenant_id": nil})
	assert.False(t, ok)
	_, ok = propsTenantID(map[string]any{"tenant_id": "bad"})
	assert.False(t, ok)
	_, ok = propsTenantID(map[string]any{"tenant_id": float64(-1)})
	assert.False(t, ok)
	_, ok = propsTenantID(map[string]any{"tenant_id": int64(-2)})
	assert.False(t, ok)
	_, ok = propsTenantID(map[string]any{"tenant_id": int(-3)})
	assert.False(t, ok)

	tid, ok := propsTenantID(map[string]any{"tenant_id": float64(11)})
	assert.True(t, ok)
	assert.Equal(t, int64(11), tid)

	tid, ok = propsTenantID(map[string]any{"tenant_id": int64(22)})
	assert.True(t, ok)
	assert.Equal(t, int64(22), tid)

	tid, ok = propsTenantID(map[string]any{"tenant_id": int(33)})
	assert.True(t, ok)
	assert.Equal(t, int64(33), tid)
}

func TestVerifyTenantOnPropsAndInstance(t *testing.T) {
	require.NoError(t, verifyTenantOnProps[unscopedVertex](context.Background(), map[string]any{}))
	assert.Error(t, verifyTenantOnProps[scopedVertex](context.Background(), map[string]any{"tenant_id": int64(5)}))
	require.NoError(t, verifyTenantOnProps[scopedVertex](platformCtx(), map[string]any{"tenant_id": int64(5)}))
	require.NoError(t, verifyTenantOnProps[scopedVertex](tenantCtx(5), map[string]any{"tenant_id": int64(5)}))
	err := verifyTenantOnProps[scopedVertex](tenantCtx(5), map[string]any{"tenant_id": int64(6)})
	assert.ErrorIs(t, err, errTenantMismatch)
	assert.ErrorIs(t, foldTenantMismatch(err), ErrDocumentNotFound)

	require.NoError(t, verifyTenantOnInstance[unscopedVertex](context.Background(), &unscopedVertex{ID: "v1"}))
	require.NoError(t, verifyTenantOnInstance[scopedVertex](context.Background(), nil))
	ent := &scopedVertex{ID: "v1", Name: "x"}
	ent.SetTenantID(5)
	assert.Error(t, verifyTenantOnInstance(context.Background(), ent))
	require.NoError(t, verifyTenantOnInstance(platformCtx(), ent))
	require.NoError(t, verifyTenantOnInstance(tenantCtx(5), ent))
	assert.ErrorIs(t, verifyTenantOnInstance(tenantCtx(6), ent), errTenantMismatch)
	assert.Nil(t, foldTenantMismatch(nil))
	assert.Equal(t, ErrInvalidRequest, foldTenantMismatch(ErrInvalidRequest))
}
