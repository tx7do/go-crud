package mixin

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTenantID_Bounds 非正数视为无租户标识；int64 正数原样保留（无截断）。
func TestTenantID_Bounds(t *testing.T) {
	var m TenantID
	assert.Nil(t, m.GetTenantID())
	m.TenantID = -1
	assert.Nil(t, m.GetTenantID())
	m.TenantID = int64(1) << 40
	got := m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(1)<<40, *got)
	m.SetTenantID(7)
	got = m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(7), *got)
}
