package nebula

// 实体 ↔ tag 属性转换约定：
//
//   - 主键：json "id" 字段（字符串 VID；图空间需 vid_string = true）
//   - 其余导出标量字段（string/bool/int*/uint*/float*）：json 标签 → tag 属性
//     （slice/map/嵌套结构等复杂字段被跳过——NebulaGraph tag 属性仅标量）
//   - 首次写入自动 CREATE TAG IF NOT EXISTS（属性集以首实体为模板，
//     ID 字段不进入属性——VID 即身份）

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

// tagSchema 描述一个 tag 的属性集（首实体模板派生）。
type tagSchema struct {
	Tag   string
	Names []string // 属性名（按字段声明序）
	Types []string // 对应 nGQL 类型
}

// buildTagSchema 从实体类型派生 tag schema（反射/json 驱动）。
func buildTagSchema[ENTITY any](tag string) (*tagSchema, error) {
	if strings.TrimSpace(tag) == "" {
		return nil, fmt.Errorf("%w: tag name is empty", ErrInvalidRequest)
	}
	sample := new(ENTITY)
	rv := reflect.ValueOf(sample)
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: entity must be a struct", ErrInvalidRequest)
	}

	schema := &tagSchema{Tag: tag}
	appendStructFields(rv.Type(), schema)
	if len(schema.Names) == 0 {
		return nil, fmt.Errorf("%w: entity has no scalar properties", ErrInvalidRequest)
	}
	return schema, nil
}

// appendStructFields 递归收集结构体及其匿名嵌入字段（如 mixin.TenantID）的标量属性。
func appendStructFields(rt reflect.Type, schema *tagSchema) {
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Anonymous && f.Type.Kind() == reflect.Struct && f.Tag.Get("json") == "" {
			appendStructFields(f.Type, schema)
			continue
		}
		jsonName := strings.Split(f.Tag.Get("json"), ",")[0]
		if jsonName == "-" {
			continue
		}
		if jsonName == "id" {
			continue // VID 即身份，不进属性
		}
		ngType, ok := goFieldToNebulaType(f.Type)
		if !ok {
			continue // 复杂类型跳过
		}
		if jsonName == "" {
			jsonName = strings.ToLower(f.Name)
		}
		schema.Names = append(schema.Names, jsonName)
		schema.Types = append(schema.Types, ngType)
	}
}

// goFieldToNebulaType 把 Go 标量字段映射为 nGQL 属性类型。
func goFieldToNebulaType(t reflect.Type) (string, bool) {
	switch t.Kind() {
	case reflect.String:
		return "string", true
	case reflect.Bool:
		return "bool", true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return "int64", true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "int64", true
	case reflect.Float32, reflect.Float64:
		return "double", true
	}
	return "", false
}

// CreateStatement 生成 CREATE TAG IF NOT EXISTS 语句。
func (s *tagSchema) CreateStatement() string {
	var b strings.Builder
	b.WriteString("CREATE TAG IF NOT EXISTS ")
	b.WriteString(QuoteIdent(s.Tag))
	b.WriteString(" (")
	for i, name := range s.Names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(QuoteIdent(name))
		b.WriteByte(' ')
		b.WriteString(s.Types[i])
	}
	b.WriteString(")")
	return b.String()
}

// InsertStatement 生成单条 INSERT VERTEX 语句（值已转义）。
func (s *tagSchema) InsertStatement(vid string, props map[string]any) string {
	var b strings.Builder
	b.WriteString("INSERT VERTEX ")
	b.WriteString(QuoteIdent(s.Tag))
	b.WriteString(" (")
	b.WriteString(strings.Join(s.quotedNames(), ", "))
	b.WriteString(") VALUES ")
	b.WriteString(QuoteVID(vid))
	b.WriteString(":(")
	for i, name := range s.Names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(FormatValue(props[name]))
	}
	b.WriteString(")")
	return b.String()
}

// quotedNames 反引号归一后的属性名列表。
func (s *tagSchema) quotedNames() []string {
	out := make([]string, 0, len(s.Names))
	for _, n := range s.Names {
		out = append(out, QuoteIdent(n))
	}
	return out
}

// encodeEntity 把实体编码为（VID, 属性 map）。
func encodeEntity[ENTITY any](ent *ENTITY) (string, map[string]any, error) {
	if ent == nil {
		return "", nil, fmt.Errorf("%w: entity is nil", ErrInvalidRequest)
	}
	raw, err := json.Marshal(ent)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	vid, _ := m["id"].(string)
	if vid == "" {
		return "", nil, fmt.Errorf("%w: entity id must be a non-empty string", ErrInvalidRequest)
	}
	delete(m, "id")

	// 归一元数据：JSON 数字统一还原为 int64（整数）或 float64
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch t := v.(type) {
		case float64:
			if t == float64(int64(t)) {
				out[k] = int64(t)
			} else {
				out[k] = t
			}
		case string, bool:
			out[k] = t
		default:
			// 复杂类型跳过
		}
	}
	return vid, out, nil
}

// decodeVertex 把 props map 解码为实体（注入 VID）。
func decodeVertex[ENTITY any](vid string, props map[string]any) (*ENTITY, error) {
	m := make(map[string]any, len(props)+1)
	for k, v := range props {
		m[k] = v
	}
	m["id"] = vid
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	ent := new(ENTITY)
	if err := json.Unmarshal(raw, ent); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	return ent, nil
}

// sortedKeys 稳定输出键序（测试/日志确定性）。
func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
