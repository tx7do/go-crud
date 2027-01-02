package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/mongodb/query"
)

// 本文件补充 Processor 各算子对**非常规取值形态**（[]byte / []any / fmt.Stringer /
// nil / 非法字段名）的行为覆盖，并断言实际生成的过滤文档内容。

type stringerVal struct{ v string }

func (s stringerVal) String() string { return s.v }

// filterOf 提取 builder 当前过滤文档（无过滤时为空 M）。
func filterOf(t *testing.T, qb *query.Builder) bsonV2.M {
	t.Helper()
	fAny, _, err := qb.BuildFind()
	require.NoError(t, err)
	m, ok := fAny.(bsonV2.M)
	require.True(t, ok)
	return m
}

// TestProcess_NilBuilderAndUnknownOp Process 对 nil builder 与未知算子的行为。
func TestProcess_NilBuilderAndUnknownOp(t *testing.T) {
	poc := NewProcessor()

	assert.Nil(t, poc.Process(nil, paginationV1.Operator_EQ, "name", "v", nil))

	// 未知算子：原样返回 builder
	qb := query.NewQueryBuilder()
	got := poc.Process(qb, paginationV1.Operator(9999), "name", "v", nil)
	assert.Same(t, qb, got)
	assert.Empty(t, filterOf(t, got))
}

// TestMakeKey_Keys 键构造：点路径、非法 JSON key、空白。
func TestMakeKey_Keys(t *testing.T) {
	poc := NewProcessor()

	assert.Equal(t, "user_name.attrKey", poc.makeKey("userName.attrKey")) // 仅首段 snake_case，JSON key 保持原样
	assert.Equal(t, "name", poc.makeKey("  name  "))
	assert.Equal(t, "", poc.makeKey(""))
	assert.Equal(t, "", poc.makeKey("user.hello world")) // JSON key 非法
	assert.Equal(t, "", poc.makeKey("user.a;b"))         // JSON key 非法
}

// TestAppendFilter_NilCond appendFilter 对空条件的短路。
func TestAppendFilter_NilCond(t *testing.T) {
	poc := NewProcessor()
	qb := query.NewQueryBuilder()
	got := poc.appendFilter(qb, nil)
	assert.Same(t, qb, got)
	assert.Empty(t, filterOf(t, qb))

	got = poc.appendFilter(qb, bsonV2.M{})
	assert.Same(t, qb, got)
}

// TestIn_ValueShapes In 各取值形态。
func TestIn_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// []byte JSON 数组
	qb := query.NewQueryBuilder()
	poc.In(qb, "status", []byte(`["a","b"]`), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{"a", "b"}}}, filterOf(t, qb))

	// []byte 逗号分隔
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", []byte("x, y"), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{"x", "y"}}}, filterOf(t, qb))

	// []byte 单值
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", []byte("only"), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{"only"}}}, filterOf(t, qb))

	// []byte 空且有 values 兜底
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", []byte(""), []any{1, 2})
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{1, 2}}}, filterOf(t, qb))

	// []any 非空
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", []any{"m", 2}, nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{"m", 2}}}, filterOf(t, qb))

	// []any 空：永假条件（$expr 文档）
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", []any{}, nil)
	f := filterOf(t, qb)
	assert.Contains(t, f, "$expr")

	// 非字符串标量：单值兜底
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", 42, nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$in": []any{42}}}, filterOf(t, qb))

	// value 与 values 均空：不追加条件
	qb = query.NewQueryBuilder()
	poc.In(qb, "status", nil, nil)
	assert.Empty(t, filterOf(t, qb))

	// 非法字段名：不追加条件（防注入）
	qb = query.NewQueryBuilder()
	poc.In(qb, "user.hello world", "a", nil)
	assert.Empty(t, filterOf(t, qb))
}

// TestNotIn_ValueShapes NotIn 各取值形态。
func TestNotIn_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// []byte JSON 数组
	qb := query.NewQueryBuilder()
	poc.NotIn(qb, "status", []byte(`["a","b"]`), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{"a", "b"}}}, filterOf(t, qb))

	// []byte 逗号分隔
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", []byte("x, y"), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{"x", "y"}}}, filterOf(t, qb))

	// []byte 单值
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", []byte("only"), nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{"only"}}}, filterOf(t, qb))

	// []byte 空且有 values 兜底
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", []byte(""), []any{"deleted"})
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{"deleted"}}}, filterOf(t, qb))

	// []any 非空
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", []any{"m"}, nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{"m"}}}, filterOf(t, qb))

	// []any 空：不追加条件（与 In 的永假行为不同，注意区分）
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", []any{}, nil)
	assert.Empty(t, filterOf(t, qb))

	// 非字符串标量：单值兜底
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", 42, nil)
	assert.Equal(t, bsonV2.M{"status": bsonV2.M{"$nin": []any{42}}}, filterOf(t, qb))

	// value 与 values 均空：不追加条件
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "status", nil, nil)
	assert.Empty(t, filterOf(t, qb))

	// 非法字段名：不追加条件
	qb = query.NewQueryBuilder()
	poc.NotIn(qb, "user.hello world", "a", nil)
	assert.Empty(t, filterOf(t, qb))
}

// TestRange_ValueShapes BETWEEN 各取值形态。
func TestRange_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// []byte JSON 数组（两端）
	qb := query.NewQueryBuilder()
	poc.Range(qb, "price", []byte(`["1","9"]`), nil)
	assert.Equal(t, bsonV2.M{"price": bsonV2.M{"$gte": "1", "$lte": "9"}}, filterOf(t, qb))

	// []byte 逗号分隔
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", []byte("10, 50"), nil)
	assert.Equal(t, bsonV2.M{"price": bsonV2.M{"$gte": "10", "$lte": "50"}}, filterOf(t, qb))

	// []byte 单值：退化为等值
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", []byte("42"), nil)
	assert.Equal(t, bsonV2.M{"price": "42"}, filterOf(t, qb))

	// []any 两个元素
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", []any{1, 9}, nil)
	assert.Equal(t, bsonV2.M{"price": bsonV2.M{"$gte": 1, "$lte": 9}}, filterOf(t, qb))

	// []any 单元素：退化为等值
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", []any{7}, nil)
	assert.Equal(t, bsonV2.M{"price": 7}, filterOf(t, qb))

	// []any 空：走 values 兜底（两个元素）
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", []any{}, []any{2, 8})
	assert.Equal(t, bsonV2.M{"price": bsonV2.M{"$gte": 2, "$lte": 8}}, filterOf(t, qb))

	// values 单元素：退化为等值
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", nil, []any{5})
	assert.Equal(t, bsonV2.M{"price": 5}, filterOf(t, qb))

	// JSON 数组解析成功但长度不为 2：退化为对原始串的等值
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", `["x"]`, nil)
	assert.Equal(t, bsonV2.M{"price": `["x"]`}, filterOf(t, qb))

	// 普通字符串（无逗号、非 JSON）：等值
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", "42", nil)
	assert.Equal(t, bsonV2.M{"price": "42"}, filterOf(t, qb))

	// value 与 values 均空：不追加条件
	qb = query.NewQueryBuilder()
	poc.Range(qb, "price", nil, nil)
	assert.Empty(t, filterOf(t, qb))

	// 非法字段名：不追加条件
	qb = query.NewQueryBuilder()
	poc.Range(qb, "user.hello world", "1,2", nil)
	assert.Empty(t, filterOf(t, qb))
}

// TestExact_ValueShapes Exact 各取值形态。
func TestExact_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// 空字符串：不追加
	qb := query.NewQueryBuilder()
	poc.Exact(qb, "name", "   ")
	assert.Empty(t, filterOf(t, qb))

	// []byte
	qb = query.NewQueryBuilder()
	poc.Exact(qb, "name", []byte("bob"))
	assert.Equal(t, bsonV2.M{"name": "bob"}, filterOf(t, qb))

	// Stringer
	qb = query.NewQueryBuilder()
	poc.Exact(qb, "name", stringerVal{v: "carol"})
	assert.Equal(t, bsonV2.M{"name": "carol"}, filterOf(t, qb))

	// Stringer 空值：不追加
	qb = query.NewQueryBuilder()
	poc.Exact(qb, "name", stringerVal{v: " "})
	assert.Empty(t, filterOf(t, qb))

	// nil：不追加
	qb = query.NewQueryBuilder()
	poc.Exact(qb, "name", nil)
	assert.Empty(t, filterOf(t, qb))

	// 非法字段名：不追加
	qb = query.NewQueryBuilder()
	poc.Exact(qb, "user.hello world", "x")
	assert.Empty(t, filterOf(t, qb))
}

// TestContainsFamily_ValueShapes Contains/StartsWith/EndsWith 及其忽略大小写变体。
func TestContainsFamily_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	type fn = func(qb *query.Builder, field string, value any) *query.Builder
	fns := []struct {
		name string
		fn   fn
		want bsonV2.M
	}{
		{"Contains", poc.Contains, bsonV2.M{"$regex": ".*go.*"}},
		{"InsensitiveContains", poc.InsensitiveContains, bsonV2.M{"$regex": ".*go.*", "$options": "i"}},
		{"StartsWith", poc.StartsWith, bsonV2.M{"$regex": "^go"}},
		{"InsensitiveStartsWith", poc.InsensitiveStartsWith, bsonV2.M{"$regex": "^go", "$options": "i"}},
		{"EndsWith", poc.EndsWith, bsonV2.M{"$regex": "go$"}},
		{"InsensitiveEndsWith", poc.InsensitiveEndsWith, bsonV2.M{"$regex": "go$", "$options": "i"}},
	}

	for _, item := range fns {
		t.Run(item.name, func(t *testing.T) {
			// []byte 形态
			qb := query.NewQueryBuilder()
			item.fn(qb, "title", []byte(" go "))
			assert.Equal(t, bsonV2.M{"title": item.want}, filterOf(t, qb))

			// Stringer 形态
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", stringerVal{v: "go"})
			assert.Equal(t, bsonV2.M{"title": item.want}, filterOf(t, qb))

			// 不支持的类型：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", 42)
			assert.Empty(t, filterOf(t, qb))

			// 空串：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", "  ")
			assert.Empty(t, filterOf(t, qb))

			// 非法字段名：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "user.hello world", "go")
			assert.Empty(t, filterOf(t, qb))
		})
	}
}

// TestRegex_ValueShapes Regex/InsensitiveRegex 各取值形态。
func TestRegex_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	type fn = func(qb *query.Builder, field string, value any) *query.Builder
	fns := []struct {
		name string
		fn   fn
		want any
	}{
		{"Regex", poc.Regex, bsonV2.M{"$regex": "^a"}},
		{"InsensitiveRegex", poc.InsensitiveRegex, bsonV2.M{"$regex": "^a", "$options": "i"}},
	}

	for _, item := range fns {
		t.Run(item.name, func(t *testing.T) {
			// []byte 形态
			qb := query.NewQueryBuilder()
			item.fn(qb, "title", []byte("^a"))
			assert.Equal(t, bsonV2.M{"title": item.want}, filterOf(t, qb))

			// Stringer 形态
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", stringerVal{v: "^a"})
			assert.Equal(t, bsonV2.M{"title": item.want}, filterOf(t, qb))

			// 不支持的类型：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", 42)
			assert.Empty(t, filterOf(t, qb))

			// 空串：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "title", "")
			assert.Empty(t, filterOf(t, qb))

			// 非法字段名：不追加
			qb = query.NewQueryBuilder()
			item.fn(qb, "user.hello world", "^a")
			assert.Empty(t, filterOf(t, qb))
		})
	}
}

// TestSearch_ValueShapes Search 的兜底与短路行为。
func TestSearch_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// 字符串：退化为 contains 正则
	qb := query.NewQueryBuilder()
	poc.Search(qb, "title", "golang")
	assert.Equal(t, bsonV2.M{"title": bsonV2.M{"$regex": ".*golang.*"}}, filterOf(t, qb))

	// []byte 形态
	qb = query.NewQueryBuilder()
	poc.Search(qb, "title", []byte("go"))
	assert.Equal(t, bsonV2.M{"title": bsonV2.M{"$regex": ".*go.*"}}, filterOf(t, qb))

	// Stringer 形态
	qb = query.NewQueryBuilder()
	poc.Search(qb, "title", stringerVal{v: "go"})
	assert.Equal(t, bsonV2.M{"title": bsonV2.M{"$regex": ".*go.*"}}, filterOf(t, qb))

	// 不支持的类型：不追加
	qb = query.NewQueryBuilder()
	poc.Search(qb, "title", 42)
	assert.Empty(t, filterOf(t, qb))

	// 空串：不追加
	qb = query.NewQueryBuilder()
	poc.Search(qb, "title", "  ")
	assert.Empty(t, filterOf(t, qb))
}

// TestInsensitiveExact_ValueShapes InsensitiveExact 各取值形态。
func TestInsensitiveExact_ValueShapes(t *testing.T) {
	poc := NewProcessor()

	// []byte 形态
	qb := query.NewQueryBuilder()
	poc.InsensitiveExact(qb, "name", []byte("alice"))
	assert.Equal(t, bsonV2.M{"name": bsonV2.M{"$regex": "^alice$", "$options": "i"}}, filterOf(t, qb))

	// Stringer 形态
	qb = query.NewQueryBuilder()
	poc.InsensitiveExact(qb, "name", stringerVal{v: "alice"})
	assert.Equal(t, bsonV2.M{"name": bsonV2.M{"$regex": "^alice$", "$options": "i"}}, filterOf(t, qb))

	// 不支持的类型：不追加
	qb = query.NewQueryBuilder()
	poc.InsensitiveExact(qb, "name", 42)
	assert.Empty(t, filterOf(t, qb))

	// 空串：不追加
	qb = query.NewQueryBuilder()
	poc.InsensitiveExact(qb, "name", "")
	assert.Empty(t, filterOf(t, qb))
}
