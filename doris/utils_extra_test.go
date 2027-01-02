package doris

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// utils_extra_test.go：structToColumnsAndValues / mapToColumnsAndValues 各
// 类型分支（map/slice/struct/指针/时间）的直接覆盖。

type utilsComplexRow struct {
	ID         int             `db:"id"`
	UserName   string          `json:"userName"` // 无 db tag → 回落 json tag
	Inner      string          // 无任何 tag → 回落字段名小写
	Meta       map[string]any  `db:"meta"`
	NilMeta    map[string]any  `db:"nil_meta"`
	NilSlice   []string        `db:"nil_slice"`
	Empty      []string        `db:"empty_slice"`
	Tags       []string        `db:"tags"`
	TS         time.Time       `db:"ts"`
	TSRef      *time.Time      `db:"ts_ref"`
	NilTSRef   *time.Time      `db:"nil_ts_ref"`
	InnerRef   *utilsNestedRow `db:"inner_ref"`
	NilRef     *utilsNestedRow `db:"nil_ref"`
	PlainPtr   *int            `db:"plain_ptr"`
	unexported string          // 非导出字段应被跳过
}

type utilsNestedRow struct {
	Code int `db:"code"`
}

func TestStructToColumnsAndValues(t *testing.T) {
	now := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	iv := 5
	row := &utilsComplexRow{
		ID:       1,
		UserName: "u",
		Inner:    "i",
		Meta:     map[string]any{"k": "v"},
		NilMeta:  nil,
		NilSlice: nil,
		Empty:    []string{},
		Tags:     []string{"a", "b"},
		TS:       now,
		TSRef:    &now,
		InnerRef: &utilsNestedRow{Code: 9},
		PlainPtr: &iv,
	}

	cols, vals, err := structToColumnsAndValues(reflect.ValueOf(row))
	require.NoError(t, err)

	wantCols := []string{
		"id", "userName", "inner", "meta", "nil_meta",
		"nil_slice", "empty_slice", "tags", "ts", "ts_ref",
		"nil_ts_ref", "inner_ref", "nil_ref", "plain_ptr",
	}
	require.Equal(t, wantCols, cols)
	require.Len(t, vals, len(wantCols))

	byCol := map[string]any{}
	for i, c := range cols {
		byCol[c] = vals[i]
	}

	assert.Equal(t, 1, byCol["id"])
	assert.Equal(t, "u", byCol["userName"])
	assert.Equal(t, "i", byCol["inner"])
	assert.JSONEq(t, `{"k":"v"}`, byCol["meta"].(string))
	assert.Equal(t, "null", byCol["nil_meta"], "nil map 序列化为 JSON null")
	assert.Equal(t, "[]", byCol["nil_slice"], "nil slice → []")
	assert.Equal(t, "[]", byCol["empty_slice"], "空 slice → []")
	assert.JSONEq(t, `["a","b"]`, byCol["tags"].(string))
	assert.Equal(t, now, byCol["ts"], "time.Time 原样传递")
	assert.Equal(t, &now, byCol["ts_ref"], "*time.Time 指针原样传递（不解引用）")
	assert.Nil(t, byCol["nil_ts_ref"], "nil 时间指针 → nil")
	assert.JSONEq(t, `{"Code":9}`, byCol["inner_ref"].(string), "struct 指针序列化")
	assert.Nil(t, byCol["nil_ref"], "nil struct 指针 → nil")
	assert.Equal(t, &iv, byCol["plain_ptr"], "基础类型指针原样传递（不解引用）")

	// 值类型（非指针）结构体同样支持
	cols2, vals2, err := structToColumnsAndValues(reflect.ValueOf(utilsNestedRow{Code: 3}))
	require.NoError(t, err)
	assert.Equal(t, []string{"code"}, cols2)
	assert.Equal(t, []any{3}, vals2)

	// 非结构体输入报错
	_, _, err = structToColumnsAndValues(reflect.ValueOf(42))
	assert.Error(t, err)
	_, _, err = structToColumnsAndValues(reflect.ValueOf("str"))
	assert.Error(t, err)

	// 无效 reflect.Value 报错
	var invalid reflect.Value
	_, _, err = structToColumnsAndValues(invalid)
	assert.Error(t, err)
}

func TestMapToColumnsAndValues(t *testing.T) {
	// 扁平 + 嵌套 map
	m := map[string]any{
		"id":     1,
		"name":   "a",
		"nested": map[string]any{"k": "v"},
	}
	cols, vals, err := mapToColumnsAndValues(m)
	require.NoError(t, err)
	require.Len(t, cols, 3)
	require.Len(t, vals, 3)

	byCol := map[string]any{}
	for i, c := range cols {
		byCol[c] = vals[i]
	}
	assert.Equal(t, 1, byCol["id"])
	assert.Equal(t, "a", byCol["name"])
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(byCol["nested"].(string)), &decoded))
	assert.Equal(t, "v", decoded["k"])

	// nil map → 空列
	cols2, vals2, err := mapToColumnsAndValues(nil)
	require.NoError(t, err)
	assert.Empty(t, cols2)
	assert.Empty(t, vals2)
}
