package chroma

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/chroma/mixin"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
)

type chromaExtraViewer struct {
	tid      int64
	platform bool
}

func (v chromaExtraViewer) UserID() int64                  { return 0 }
func (v chromaExtraViewer) TenantID() int64                { return v.tid }
func (v chromaExtraViewer) OrgUnitID() int64               { return 0 }
func (v chromaExtraViewer) Permissions() []string          { return nil }
func (v chromaExtraViewer) Roles() []string                { return nil }
func (v chromaExtraViewer) DataScope() []viewer.DataScope  { return nil }
func (v chromaExtraViewer) TraceID() string                { return "" }
func (v chromaExtraViewer) HasPermission(_, _ string) bool { return false }
func (v chromaExtraViewer) IsPlatformContext() bool        { return v.platform }
func (v chromaExtraViewer) IsTenantContext() bool          { return v.tid > 0 && !v.platform }
func (v chromaExtraViewer) IsSystemContext() bool          { return false }
func (v chromaExtraViewer) ShouldAudit() bool              { return false }

func TestChromaOptionsAndDefaults(t *testing.T) {
	c := &Client{}
	WithHost("http://localhost:9000")(c)
	assert.Equal(t, "http://localhost:9000", c.host)
	WithHost("")(c)
	assert.Equal(t, "http://localhost:9000", c.host)

	WithAPIKey("secret")(c)
	assert.Equal(t, "secret", c.apiKey)

	WithTenant("t1")(c)
	assert.Equal(t, "t1", c.tenant)
	WithTenant("")(c)
	assert.Equal(t, "t1", c.tenant)

	WithDatabase("d1")(c)
	assert.Equal(t, "d1", c.database)
	WithDatabase("")(c)
	assert.Equal(t, "d1", c.database)

	WithTimeout(2 * time.Second)(c)
	assert.NotNil(t, c.httpClient)
	assert.Equal(t, 2*time.Second, c.httpClient.Timeout)
	WithTimeout(0)(c)

	hc := &http.Client{Timeout: 5 * time.Second}
	WithHTTPClient(hc)(c)
	assert.Same(t, hc, c.httpClient)
	WithHTTPClient(nil)(c)
	assert.Same(t, hc, c.httpClient)

	WithLogger(nil)(c)
	assert.NotNil(t, defaultHTTPClient(time.Second))

	var nilClient *Client
	nilClient.Close()
}

func TestChromaErrors(t *testing.T) {
	assert.False(t, isNotFoundErr(nil))
	assert.True(t, isNotFoundErr(errors.New("collection not found")))
	assert.True(t, isNotFoundErr(errors.New("does not exist")))
	assert.False(t, isNotFoundErr(errors.New("timeout")))

	assert.Nil(t, wrapError(nil, ErrRequestFailed))
	assert.ErrorIs(t, wrapError(errors.New("not found"), ErrRequestFailed), ErrIndexNotFound)
	assert.ErrorIs(t, wrapError(errors.New("already exists"), ErrRequestFailed), ErrIndexAlreadyExists)
	raw := errors.New("other")
	assert.Equal(t, raw, wrapError(raw, nil))
	assert.ErrorIs(t, wrapError(raw, ErrInsertDocument), ErrInsertDocument)
}

func TestChromaTenantEnforceExtra(t *testing.T) {
	type scoped struct {
		mixin.TenantID
		ID string `json:"id"`
	}
	type unscoped struct {
		ID string `json:"id"`
	}

	_, ok := metadataTenantID(map[string]any{})
	assert.False(t, ok)
	_, ok = metadataTenantID(map[string]any{"tenant_id": nil})
	assert.False(t, ok)
	_, ok = metadataTenantID(map[string]any{"tenant_id": "bad"})
	assert.False(t, ok)
	_, ok = metadataTenantID(map[string]any{"tenant_id": float64(-1)})
	assert.False(t, ok)
	_, ok = metadataTenantID(map[string]any{"tenant_id": int64(-1)})
	assert.False(t, ok)
	_, ok = metadataTenantID(map[string]any{"tenant_id": int(-1)})
	assert.False(t, ok)

	tid, ok := metadataTenantID(map[string]any{"tenant_id": float64(5)})
	assert.True(t, ok)
	assert.Equal(t, int64(5), tid)
	tid, ok = metadataTenantID(map[string]any{"tenant_id": int64(6)})
	assert.True(t, ok)
	assert.Equal(t, int64(6), tid)
	tid, ok = metadataTenantID(map[string]any{"tenant_id": int(7)})
	assert.True(t, ok)
	assert.Equal(t, int64(7), tid)

	tctx := viewer.WithContext(context.Background(), chromaExtraViewer{tid: 5})
	pctx := viewer.WithContext(context.Background(), chromaExtraViewer{platform: true})

	require.NoError(t, verifyTenantOnMetadata[unscoped](context.Background(), map[string]any{}))
	assert.Error(t, verifyTenantOnMetadata[scoped](context.Background(), map[string]any{}))
	require.NoError(t, verifyTenantOnMetadata[scoped](pctx, map[string]any{}))
	require.NoError(t, verifyTenantOnMetadata[scoped](tctx, map[string]any{"tenant_id": int64(5)}))
	err := verifyTenantOnMetadata[scoped](tctx, map[string]any{"tenant_id": int64(9)})
	assert.ErrorIs(t, err, errTenantMismatch)
	assert.ErrorIs(t, foldTenantMismatch(err), ErrDocumentNotFound)
	assert.Nil(t, foldTenantMismatch(nil))
	assert.Equal(t, ErrInvalidRequest, foldTenantMismatch(ErrInvalidRequest))

	require.NoError(t, verifyTenantOnInstance[unscoped](context.Background(), &unscoped{ID: "1"}))
	require.NoError(t, verifyTenantOnInstance[scoped](context.Background(), nil))
	ent := &scoped{ID: "1"}
	ent.SetTenantID(5)
	assert.Error(t, verifyTenantOnInstance(context.Background(), ent))
	require.NoError(t, verifyTenantOnInstance(pctx, ent))
	require.NoError(t, verifyTenantOnInstance(tctx, ent))
	assert.ErrorIs(t, verifyTenantOnInstance(viewer.WithContext(context.Background(), chromaExtraViewer{tid: 9}), ent), errTenantMismatch)
}

func TestChromaMetricSpaceAndDistance(t *testing.T) {
	assert.Equal(t, "cosine", metricSpace(vector.MetricCosine))
	assert.Equal(t, "l2", metricSpace(vector.MetricEuclidean))
	assert.Equal(t, "ip", metricSpace(vector.MetricDotProduct))

	assert.Equal(t, vector.MetricCosine, distanceToScoreMetric(vector.MetricCosine))
	assert.Equal(t, vector.MetricEuclidean, distanceToScoreMetric(vector.MetricEuclidean))
	assert.Equal(t, vector.MetricDotProduct, distanceToScoreMetric(vector.MetricDotProduct))
}

func TestChromaWhereExtraTypes(t *testing.T) {
	// bool & float eq / neq
	for _, op := range []paginationV1.Operator{paginationV1.Operator_EQ, paginationV1.Operator_NEQ} {
		w, _, err := buildWhere(t, &paginationV1.FilterCondition{
			Field: "active", Op: op,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "true"},
		})
		require.NoError(t, err)
		assert.NotNil(t, w)

		w, _, err = buildWhere(t, &paginationV1.FilterCondition{
			Field: "score", Op: op,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "3.14"},
		})
		require.NoError(t, err)
		assert.NotNil(t, w)
	}

	// float comparisons
	for _, op := range []paginationV1.Operator{paginationV1.Operator_GT, paginationV1.Operator_GTE, paginationV1.Operator_LT, paginationV1.Operator_LTE} {
		w, _, err := buildWhere(t, &paginationV1.FilterCondition{
			Field: "score", Op: op,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "2.5"},
		})
		require.NoError(t, err)
		assert.NotNil(t, w)
	}

	// float & bool IN
	w, _, err := buildWhere(t, &paginationV1.FilterCondition{Field: "score", Op: paginationV1.Operator_IN, Values: []string{"1.1", "2.2"}})
	require.NoError(t, err)
	assert.NotNil(t, w)

	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "active", Op: paginationV1.Operator_IN, Values: []string{"true", "false"}})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// int single IN
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "id", Op: paginationV1.Operator_IN, Values: []string{"1", "2"}})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// float BETWEEN
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "score", Op: paginationV1.Operator_BETWEEN, Values: []string{"1.5", "9.5"}})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// invalid BETWEEN (missing upper bound) → ignored
	w, _, err = buildWhere(t, &paginationV1.FilterCondition{Field: "score", Op: paginationV1.Operator_BETWEEN, Values: []string{"1.5"}})
	require.NoError(t, err)
	assert.Nil(t, w)

	// OR group
	w, _, err = NewChromaFilter().BuildWhere(&paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{Field: "a", Op: paginationV1.Operator_EQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "1"}},
			{Field: "b", Op: paginationV1.Operator_EQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "2"}},
		},
	})
	require.NoError(t, err)
	assert.NotNil(t, w)

	// mergeWhere branches
	eqA := chroma.EqString("a", "1")
	eqB := chroma.EqString("b", "2")
	assert.Nil(t, mergeWhere(nil, nil))
	assert.Equal(t, eqA, mergeWhere(eqA, nil))
	assert.Equal(t, eqB, mergeWhere(nil, eqB))
	assert.NotNil(t, mergeWhere(eqA, eqB))
}

func TestChromaRecordExtra(t *testing.T) {
	type doc struct {
		ID        string    `json:"id"`
		Document  string    `json:"document"`
		Title     string    `json:"title"`
		Embedding []float32 `json:"embedding" chroma:"embedding"`
	}
	id, text, md, emb, err := encodeEntity(&doc{ID: "d1", Document: "body", Title: "hi", Embedding: []float32{0.1, 0.2}})
	require.NoError(t, err)
	assert.Equal(t, "d1", id)
	assert.Equal(t, "body", text)
	assert.Equal(t, "hi", md["title"])
	assert.Equal(t, []float32{0.1, 0.2}, emb)

	_, _, _, _, err = encodeEntity[doc](nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, _, _, _, err = encodeEntity(&doc{Title: "no-id"})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	assert.Equal(t, "123", documentIDValue("123"))
	assert.Equal(t, "abc", documentIDValue("abc"))

	dm, err := newDocumentMetadata(nil)
	require.NoError(t, err)
	assert.NotNil(t, dm)

	dm, err = newDocumentMetadata(map[string]any{"k": "v", "n": int64(2), "f": 1.5, "b": true})
	require.NoError(t, err)
	mdMap := metadataToMap(dm)
	assert.Equal(t, "v", mdMap["k"])
	assert.Equal(t, true, mdMap["b"])
}
