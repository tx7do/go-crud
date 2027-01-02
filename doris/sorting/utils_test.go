package sorting

import (
	"testing"
)

// TestToDirection 直接覆盖 toDirection 的升/降序分支。
func TestToDirection(t *testing.T) {
	if got := toDirection(true); got != "DESC" {
		t.Fatalf("toDirection(true) = %q, want DESC", got)
	}
	if got := toDirection(false); got != "ASC" {
		t.Fatalf("toDirection(false) = %q, want ASC", got)
	}
}
