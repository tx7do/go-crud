package mixin

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

func TestAutoIncrementID_GormDBDataType(t *testing.T) {
	var a AutoIncrementID
	var a64 AutoIncrementID64
	db := &gorm.DB{Config: &gorm.Config{}}
	assert.Equal(t, "", a.GormDBDataType(db, &schema.Field{}))
	assert.Equal(t, "", a64.GormDBDataType(db, &schema.Field{}))
}

func TestIsEnabled_BeforeCreate(t *testing.T) {
	var m IsEnabled
	require.NoError(t, m.BeforeCreate(nil))
	require.NotNil(t, m.IsEnabled)
	assert.True(t, *m.IsEnabled)

	f := false
	m.IsEnabled = &f
	require.NoError(t, m.BeforeCreate(nil))
	assert.False(t, *m.IsEnabled)
}

func TestMetadata_BeforeSave(t *testing.T) {
	var m Metadata
	assert.NoError(t, m.BeforeSave(nil))
}

func TestSortOrder_BeforeCreate(t *testing.T) {
	var m SortOrder
	require.NoError(t, m.BeforeCreate(nil))
	require.NotNil(t, m.SortOrder)
	assert.Equal(t, int32(0), *m.SortOrder)
}

func TestStatus_BeforeCreate(t *testing.T) {
	var m Status
	require.NoError(t, m.BeforeCreate(nil))
	assert.Equal(t, uint8(1), m.Status)

	m.Status = 3
	require.NoError(t, m.BeforeCreate(nil))
	assert.Equal(t, uint8(3), m.Status)
}

func TestStringID_BeforeCreate(t *testing.T) {
	var m StringID
	require.NoError(t, m.BeforeCreate(nil))
	assert.NotEmpty(t, m.ID)
	assert.LessOrEqual(t, len(m.ID), 25)

	m.ID = "valid_id-123"
	require.NoError(t, m.BeforeCreate(nil))

	m.ID = strings.Repeat("a", 26)
	assert.Error(t, m.BeforeCreate(nil))

	m.ID = "bad id!"
	assert.Error(t, m.BeforeCreate(nil))
}

func TestSwitchStatus_Hooks(t *testing.T) {
	var m SwitchStatus
	require.NoError(t, m.BeforeCreate(nil))
	require.NotNil(t, m.Status)
	assert.Equal(t, SwitchStatusOn, *m.Status)

	off := SwitchStatusOff
	m.Status = &off
	require.NoError(t, m.BeforeSave(nil))

	bad := "UNKNOWN"
	m.Status = &bad
	assert.Error(t, m.BeforeSave(nil))

	m.Status = nil
	assert.NoError(t, m.validate())
}

func TestTag_Hooks(t *testing.T) {
	var m Tag
	require.NoError(t, m.BeforeCreate(nil))
	assert.NotNil(t, m.Tags)

	m.Tags = nil
	require.NoError(t, m.BeforeSave(nil))
	assert.NotNil(t, m.Tags)
}

func TestTimeHooks(t *testing.T) {
	var ca CreatedAt
	require.NoError(t, ca.BeforeCreate(nil))
	assert.NotNil(t, ca.CreatedAt)

	var ua UpdatedAt
	require.NoError(t, ua.BeforeCreate(nil))
	assert.NotNil(t, ua.UpdatedAt)
	require.NoError(t, ua.BeforeSave(nil))

	var da DeletedAt
	require.NoError(t, da.BeforeDelete(nil))
	assert.NotNil(t, da.DeletedAt)

	var ct CreateTime
	require.NoError(t, ct.BeforeCreate(nil))
	assert.NotNil(t, ct.CreateTime)

	var ut UpdateTime
	require.NoError(t, ut.BeforeCreate(nil))
	assert.NotNil(t, ut.UpdateTime)
	require.NoError(t, ut.BeforeSave(nil))

	var dt DeleteTime
	require.NoError(t, dt.BeforeDelete(nil))
	assert.NotNil(t, dt.DeleteTime)
}

func TestTimestampHooks(t *testing.T) {
	var ct CreateTimestamp
	require.NoError(t, ct.BeforeCreate(nil))
	assert.NotNil(t, ct.CreateTime)

	var ut UpdateTimestamp
	require.NoError(t, ut.BeforeCreate(nil))
	assert.NotNil(t, ut.UpdateTime)
	require.NoError(t, ut.BeforeSave(nil))

	var dt DeleteTimestamp
	require.NoError(t, dt.BeforeDelete(nil))
	assert.NotNil(t, dt.DeleteTime)

	var ca CreatedAtTimestamp
	require.NoError(t, ca.BeforeCreate(nil))
	assert.NotNil(t, ca.CreatedAt)

	var ua UpdatedAtTimestamp
	require.NoError(t, ua.BeforeCreate(nil))
	assert.NotNil(t, ua.UpdatedAt)
	require.NoError(t, ua.BeforeSave(nil))

	var da DeletedAtTimestamp
	require.NoError(t, da.BeforeDelete(nil))
	assert.NotNil(t, da.DeletedAt)
}

func TestTreeHooks(t *testing.T) {
	var p ParentID
	assert.NoError(t, p.BeforeCreate(nil))
	assert.NoError(t, p.BeforeSave(nil))

	var p64 ParentID64
	assert.NoError(t, p64.BeforeCreate(nil))
	assert.NoError(t, p64.BeforeSave(nil))
}

func TestUuidID_Hooks(t *testing.T) {
	var m UuidID
	require.NoError(t, m.BeforeCreate(nil))
	assert.NotEqual(t, uuid.Nil, m.ID)

	m.ID = uuid.Nil
	require.NoError(t, m.BeforeSave(nil))
	assert.NotEqual(t, uuid.Nil, m.ID)
}

func TestVersion_BeforeCreate(t *testing.T) {
	var m Version
	require.NoError(t, m.BeforeCreate(nil))
	assert.Equal(t, uint32(1), m.Version)

	m.Version = 5
	require.NoError(t, m.BeforeCreate(nil))
	assert.Equal(t, uint32(5), m.Version)
}
