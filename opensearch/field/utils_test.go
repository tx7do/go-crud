package field

import (
	"testing"

	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// TestNormalizePaths_ValidAndInvalid 验证 FieldMask 路径逐段过标识符白名单：
// 合法路径（含点分隔）原样保留，含元字符/非法 UTF-8 的路径整条置空
// （此前反引号包裹导致投影/字段选择全部被拒，FieldMask 静默失效）。
func TestNormalizePaths_ValidAndInvalid(t *testing.T) {
	out := NormalizePaths([]string{"name", "user.age", "id) OR (1=1 --", "a`,b", "id\xffd' OR '1'='1"})
	if out[0] != "name" || out[1] != "user.age" {
		t.Errorf("valid paths must pass through, got %v", out)
	}
	if out[2] != "" || out[3] != "" || out[4] != "" {
		t.Errorf("hostile paths must be dropped, got %v", out)
	}
}

// TestNormalizeFieldMaskPaths 验证 nil/空 mask 为 no-op，非空 mask 先走
// FieldMask.Normalize()（规范形：camelCase + 路径排序），再逐段过白名单，
// 含空格等非法路径整条置空。
func TestNormalizeFieldMaskPaths(t *testing.T) {
	// nil 与空 paths 均为 no-op，不 panic
	NormalizeFieldMaskPaths(nil)
	NormalizeFieldMaskPaths(&fieldmaskpb.FieldMask{})

	fm := &fieldmaskpb.FieldMask{Paths: []string{"userName", "user.age", "*", "bad path!", ""}}
	NormalizeFieldMaskPaths(fm)
	// Normalize() 规范化并排序：""（原空）与 "bad path!"（白名单拒绝）置空前两个，
	// 其余按字典序输出。
	want := []string{"", "", "user.age", "userName", "*"}
	for i, w := range want {
		if fm.Paths[i] != w {
			t.Fatalf("path[%d] = %q, want %q (all: %v)", i, fm.Paths[i], w, fm.Paths)
		}
	}
}
