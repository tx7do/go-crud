package mixin

import (
	"testing"

	"github.com/tx7do/go-crud/viewer"
)

func TestTenantID(t *testing.T) {
	var m TenantID
	var _ viewer.ScopedModel = &m

	if m.GetTenantID() != nil {
		t.Fatalf("expected nil initial TenantID, got %v", *m.GetTenantID())
	}
	m.SetTenantID(42)
	if m.GetTenantID() == nil || *m.GetTenantID() != 42 {
		t.Fatalf("expected TenantID=42, got %v", m.GetTenantID())
	}
}
