package mixin

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTenantID_Bounds 指针语义边界：nil 未设置，0/大值原样保留。
func TestTenantID_Bounds(t *testing.T) {
	var m TenantID
	assert.Nil(t, m.GetTenantID())
	m.SetTenantID(7)
	got := m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(7), *got)

	zero := int64(0)
	m.TenantID = &zero
	got = m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(0), *got, "pointer semantics keep the zero value distinct from nil")

	large := int64(1) << 40
	m.TenantID = &large
	got = m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(1)<<40, *got)
}
