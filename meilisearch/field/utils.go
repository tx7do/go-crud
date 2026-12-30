package field

import (
	"regexp"
	"strings"

	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// NormalizeFieldMaskPaths normalizes the paths in the given FieldMask to snake_case
func NormalizeFieldMaskPaths(fm *fieldmaskpb.FieldMask) {
	if fm == nil || len(fm.GetPaths()) == 0 {
		return
	}

	fm.Normalize()

	fm.Paths = NormalizePaths(fm.Paths)
}

var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// NormalizePaths 将字段路径标准化：每一段都必须通过标识符白名单，
// 含特殊字符/非法 UTF-8 的路径整条置空（调用方跳过空串）。
// 注意：此处只校验不加引号——投影字段是白名单化后的字符串 key，
// 保留 "*" 供全选语义。
func NormalizePaths(fields []string) []string {
	res := make([]string, len(fields))
	for i, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			res[i] = f
			continue
		}
		parts := strings.Split(f, ".")
		valid := true
		for j, p := range parts {
			p = strings.TrimSpace(p)
			if p == "*" {
				parts[j] = p
				continue
			}
			if !identifierPattern.MatchString(p) {
				valid = false
				break
			}
			parts[j] = p
		}
		if !valid {
			res[i] = ""
			continue
		}
		res[i] = strings.Join(parts, ".")
	}
	return res
}
