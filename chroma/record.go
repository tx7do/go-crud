package chroma

// 实体 ↔ Chroma 记录转换约定：
//
//   - 主键：json "id" 字段（字符串；数值字段由调用方先格式化为字符串）
//   - 文档文本：`chroma:"document"` 标签的 string 字段（缺省键 "document"）
//   - 向量：`chroma:"embedding"` 标签的 []float32 字段（读写均可携带）
//   - 其余导出标量字段（string/bool/int*/uint*/float*）：json 标签 → 元数据
//     （Chroma 元数据仅支持 string/int64/float64/bool 标量；slice/struct 等
//     复杂字段被跳过，见 encodeMetadata）
//
// 解码逆过程：元数据 + 文档文本合成为单一 map 后按 json 标签解码。

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
)

// DocumentKey 文档文本在合成 map 中的键（同时也是推荐的 json 标签名）。
const DocumentKey = "document"

// EmbeddingKey 向量字段在实体上的推荐标签值（chroma:"embedding"）。
const EmbeddingKey = "embedding"

// encodeMetadata 把实体编码为（ID, 文档文本, 元数据, 向量）四元组。
func encodeEntity[ENTITY any](ent *ENTITY) (id string, document string, metadata map[string]any, embedding []float32, err error) {
	if ent == nil {
		return "", "", nil, nil, fmt.Errorf("%w: entity is nil", ErrInvalidRequest)
	}
	raw, err := json.Marshal(ent)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}

	id, _ = m["id"].(string)
	if id == "" {
		return "", "", nil, nil, fmt.Errorf("%w: entity id must be a non-empty string", ErrInvalidRequest)
	}

	if doc, ok := m[DocumentKey]; ok {
		document, _ = doc.(string)
		delete(m, DocumentKey)
	}

	embedding = extractEmbedding(ent)

	metadata = encodeMetadata(m)
	return id, document, metadata, embedding, nil
}

// extractEmbedding 反射提取 `chroma:"embedding"` 标签的 []float32 字段。
func extractEmbedding[ENTITY any](ent *ENTITY) []float32 {
	rv := reflect.ValueOf(ent)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return nil
	}
	rt := rv.Elem()
	if rt.Kind() != reflect.Struct {
		return nil
	}
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Type().Field(i)
		if tag, ok := f.Tag.Lookup("chroma"); ok && strings.TrimSpace(tag) == EmbeddingKey {
			if vec, ok := rt.Field(i).Interface().([]float32); ok {
				return vec
			}
		}
	}
	return nil
}

// encodeMetadata 归一元数据 map：仅保留 Chroma 支持的标量类型
// （string/bool/整型/浮点），复杂类型跳过（不报错——文档模型即扁平标量）。
func encodeMetadata(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch t := v.(type) {
		case string:
			out[k] = t
		case bool:
			out[k] = t
		case float64:
			// JSON 解码的数字统一为 float64：整数值还原为 int64
			if t == float64(int64(t)) {
				out[k] = int64(t)
			} else {
				out[k] = t
			}
		default:
			// slice / map / nil 等复杂类型跳过
		}
	}
	return out
}

// newDocumentMetadata 把 map 元数据包装为 SDK DocumentMetadata。
func newDocumentMetadata(metadata map[string]any) (chroma.DocumentMetadata, error) {
	if metadata == nil {
		return chroma.NewDocumentMetadata(), nil
	}
	return chroma.NewDocumentMetadataFromMap(metadata)
}

// decodeEntity 把命中文档（ID + 文档文本 + 元数据 + 向量）解码为实体。
func decodeEntity[ENTITY any](id string, document string, metadata map[string]any, embedding []float32) (*ENTITY, error) {
	m := make(map[string]any, len(metadata)+2)
	for k, v := range metadata {
		m[k] = v
	}
	m["id"] = id
	if document != "" {
		m[DocumentKey] = document
	}
	if embedding != nil {
		m[EmbeddingKey] = embedding
	}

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

// documentIDValue 元数据/文档 id 的字符串形态助手（供调试与测试）。
func documentIDValue(id string) string {
	// 保留数值字符串原样（不重新格式化），与写入端 strconv.FormatInt 对齐
	if _, err := strconv.ParseInt(id, 10, 64); err == nil {
		return id
	}
	return id
}

// RecordRow 取回文档的原始行（供泛型解码与租户校验）。
type RecordRow struct {
	ID        string
	Text      string
	Metadata  map[string]any
	Embedding []float32
}

// entitiesToSlice 把任意实体参数归一为切片（[]T / []*T / T）。
func entitiesToSlice(ents any) ([]any, error) {
	if ents == nil {
		return nil, fmt.Errorf("%w: entities is nil", ErrInvalidRequest)
	}
	rv := reflect.ValueOf(ents)
	if rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil, fmt.Errorf("%w: entities is nil", ErrInvalidRequest)
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		out := make([]any, 0, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out = append(out, rv.Index(i).Interface())
		}
		return out, nil
	default:
		return []any{rv.Interface()}, nil
	}
}

// encodeEntityAny 非泛型实体编码（元素来自 entitiesToSlice 反射展开）。
func encodeEntityAny(item any) (id string, text string, metadata map[string]any, embedding []float32, err error) {
	raw, err := json.Marshal(item)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	id, _ = m["id"].(string)
	if id == "" {
		return "", "", nil, nil, fmt.Errorf("%w: entity id must be a non-empty string", ErrInvalidRequest)
	}
	if doc, ok := m[DocumentKey]; ok {
		text, _ = doc.(string)
		delete(m, DocumentKey)
	}
	embedding = extractEmbeddingValue(item)
	metadata = encodeMetadata(m)
	return id, text, metadata, embedding, nil
}

// extractEmbeddingValue 反射提取任意实体上 chroma:"embedding" 标签的 []float32。
func extractEmbeddingValue(item any) []float32 {
	rv := reflect.ValueOf(item)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return nil
	}
	for i := 0; i < rv.NumField(); i++ {
		f := rv.Type().Field(i)
		if tag, ok := f.Tag.Lookup("chroma"); ok && strings.TrimSpace(tag) == EmbeddingKey {
			if vec, ok := rv.Field(i).Interface().([]float32); ok {
				return vec
			}
		}
	}
	return nil
}

// metadataToMap 把 SDK DocumentMetadata 展开为普通 map（经 JSON 中转，
// DocumentMetadata 接口无键枚举方法，MarshalJSON 是官方导出路径）。
func metadataToMap(md chroma.DocumentMetadata) map[string]any {
	out := make(map[string]any)
	if md == nil {
		return out
	}
	raw, err := json.Marshal(md)
	if err != nil {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

// decodeGetResult 把 SDK Get 结果解码为原始行切片。
func decodeGetResult(res chroma.GetResult) ([]*RecordRow, error) {
	if res == nil {
		return nil, nil
	}
	ids := res.GetIDs()
	docs := res.GetDocuments()
	mds := res.GetMetadatas()
	embs := res.GetEmbeddings()

	n := len(ids)
	rows := make([]*RecordRow, 0, n)
	for i := 0; i < n; i++ {
		row := &RecordRow{ID: string(ids[i])}
		if i < len(docs) && docs[i] != nil {
			row.Text = docs[i].ContentString()
		}
		if i < len(mds) && mds[i] != nil {
			row.Metadata = metadataToMap(mds[i])
		}
		if i < len(embs) && embs[i] != nil {
			row.Embedding = embs[i].ContentAsFloat32()
		}
		rows = append(rows, row)
	}
	return rows, nil
}
