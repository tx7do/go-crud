package nebula

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testVertexEntity struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Age     int64    `json:"age"`
	Score   float64  `json:"score"`
	Active  bool     `json:"active"`
	Ignored string   `json:"-"`
	Tags    []string `json:"tags"`
}

func TestBuildTagSchema(t *testing.T) {
	schema, err := buildTagSchema[testVertexEntity]("person")
	require.NoError(t, err)
	assert.Equal(t, "person", schema.Tag)
	assert.Equal(t, []string{"name", "age", "score", "active"}, schema.Names)
	assert.Equal(t, []string{"string", "int64", "double", "bool"}, schema.Types)

	assert.Equal(t,
		"CREATE TAG IF NOT EXISTS person (name string, age int64, score double, active bool)",
		schema.CreateStatement(),
	)
	assert.Equal(t,
		"INSERT VERTEX person (name, age, score, active) VALUES 'u1':('Alice', 30, 9.5, true)",
		schema.InsertStatement("u1", map[string]any{
			"name":   "Alice",
			"age":    int64(30),
			"score":  9.5,
			"active": true,
		}),
	)
}

func TestBuildTagSchema_Errors(t *testing.T) {
	_, err := buildTagSchema[testVertexEntity]("")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = buildTagSchema[string]("s")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	type emptyEntity struct {
		ID string `json:"id"`
	}
	_, err = buildTagSchema[emptyEntity]("empty")
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestEncodeAndDecodeVertex(t *testing.T) {
	ent := &testVertexEntity{
		ID:     "v1",
		Name:   "Bob",
		Age:    25,
		Score:  8.25,
		Active: true,
		Tags:   []string{"a", "b"},
	}
	vid, props, err := encodeEntity(ent)
	require.NoError(t, err)
	assert.Equal(t, "v1", vid)
	assert.Equal(t, map[string]any{
		"name":   "Bob",
		"age":    int64(25),
		"score":  8.25,
		"active": true,
	}, props)

	got, err := decodeVertex[testVertexEntity](vid, props)
	require.NoError(t, err)
	assert.Equal(t, "v1", got.ID)
	assert.Equal(t, "Bob", got.Name)
	assert.Equal(t, int64(25), got.Age)
	assert.Equal(t, 8.25, got.Score)
	assert.True(t, got.Active)
}

func TestEncodeEntity_MissingID(t *testing.T) {
	_, _, err := encodeEntity[testVertexEntity](nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, _, err = encodeEntity(&testVertexEntity{Name: "NoID"})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestBuildTagSchema_UnexportedAndDefaultName(t *testing.T) {
	type mixedEntity struct {
		ID      string `json:"id"`
		hidden  string //nolint:unused
		Counter uint64
	}
	schema, err := buildTagSchema[mixedEntity]("mixed")
	require.NoError(t, err)
	assert.Equal(t, []string{"counter"}, schema.Names)
	assert.Equal(t, []string{"int64"}, schema.Types)
}
