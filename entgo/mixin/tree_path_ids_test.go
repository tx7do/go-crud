package mixin

import "testing"

// TestTreePathIDsFieldType 验证 64 位变体的 ancestor_ids 使用 []int64，
// 与全库 int64 ID 契约一致；32 位变体保持 []uint32。
func TestTreePathIDsFieldType(t *testing.T) {
	if got := (TreePathIDs{}).Fields()[0].Descriptor().Info.Ident; got != "[]uint32" {
		t.Errorf("TreePathIDs ancestor_ids type = %q, want %q", got, "[]uint32")
	}
	if got := (TreePathIDs64{}).Fields()[0].Descriptor().Info.Ident; got != "[]int64" {
		t.Errorf("TreePathIDs64 ancestor_ids type = %q, want %q", got, "[]int64")
	}
}
