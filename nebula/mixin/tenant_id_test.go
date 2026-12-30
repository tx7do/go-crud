package mixin

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTenantID(t *testing.T) {
	var m TenantID
	assert.Nil(t, m.GetTenantID())

	m.SetTenantID(-1)
	assert.Nil(t, m.GetTenantID())

	m.SetTenantID(0)
	assert.Nil(t, m.GetTenantID())

	m.SetTenantID(123456)
	got := m.GetTenantID()
	require.NotNil(t, got)
	assert.Equal(t, int64(123456), *got)
}
