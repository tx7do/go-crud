package mixin

import (
	"testing"

	"entgo.io/ent"
	"github.com/stretchr/testify/assert"
)

func TestEntgoMixins_Fields(t *testing.T) {
	cases := []struct {
		name  string
		mixin ent.Mixin
	}{
		{"Archived", Archived{}},
		{"AuditStatus", AuditStatus{}},
		{"AutoIncrementId", AutoIncrementId{}},
		{"AutoIncrementId64", AutoIncrementId64{}},
		{"Description", Description{}},
		{"IpAddress", IpAddress{}},
		{"IsEnabled", IsEnabled{}},
		{"Enabled", Enabled{}},
		{"CreatorId", CreatorId{}},
		{"CreateBy", CreateBy{}},
		{"CreateBy64", CreateBy64{}},
		{"UpdateBy", UpdateBy{}},
		{"UpdateBy64", UpdateBy64{}},
		{"DeleteBy", DeleteBy{}},
		{"DeleteBy64", DeleteBy64{}},
		{"CreatedBy", CreatedBy{}},
		{"CreatedBy64", CreatedBy64{}},
		{"UpdatedBy", UpdatedBy{}},
		{"UpdatedBy64", UpdatedBy64{}},
		{"DeletedBy", DeletedBy{}},
		{"DeletedBy64", DeletedBy64{}},
		{"OperatorID", OperatorID{}},
		{"OperatorID64", OperatorID64{}},
		{"AuditorID", AuditorID{}},
		{"AuditorID64", AuditorID64{}},
		{"Remark", Remark{}},
		{"SoftDelete", SoftDelete{}},
		{"SoftDelete64", SoftDelete64{}},
		{"SortOrder", SortOrder{}},
		{"StringId", StringId{}},
		{"SwitchStatus", SwitchStatus{}},
		{"BoolStatus", BoolStatus{}},
		{"TinyIntStatus", TinyIntStatus{}},
		{"EnableEnumStatus", EnableEnumStatus{}},
		{"ActiveStatus", ActiveStatus{}},
		{"Tag", Tag{}},
		{"CreatedAt", CreatedAt{}},
		{"UpdatedAt", UpdatedAt{}},
		{"DeletedAt", DeletedAt{}},
		{"TimeAt", TimeAt{}},
		{"CreateTime", CreateTime{}},
		{"UpdateTime", UpdateTime{}},
		{"DeleteTime", DeleteTime{}},
		{"Time", Time{}},
		{"CreateTimestamp", CreateTimestamp{}},
		{"UpdateTimestamp", UpdateTimestamp{}},
		{"DeleteTimestamp", DeleteTimestamp{}},
		{"Timestamp", Timestamp{}},
		{"CreatedAtTimestamp", CreatedAtTimestamp{}},
		{"UpdatedAtTimestamp", UpdatedAtTimestamp{}},
		{"DeletedAtTimestamp", DeletedAtTimestamp{}},
		{"TimestampAt", TimestampAt{}},
		{"ParentID", ParentID{}},
		{"ParentID64", ParentID64{}},
		{"TreePath", TreePath{}},
		{"UuidId", UuidId{}},
		{"Version", Version{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fields := tc.mixin.Fields()
			assert.NotEmpty(t, fields)
		})
	}
}

func TestEntgoMixins_HooksInterceptorsPolicy(t *testing.T) {
	assert.NotEmpty(t, SoftDelete{}.Interceptors())
	assert.NotEmpty(t, SoftDelete64{}.Interceptors())
	assert.NotNil(t, TenantID[uint32]{}.Policy())
	assert.NotNil(t, TenantID[int64]{}.Policy())
	_ = TreePath{}.Hooks()
	_ = Audit{}.Hooks()
}
