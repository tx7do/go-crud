package chroma

import (
	"context"
	"fmt"

	"github.com/tx7do/go-wind/log"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
	"github.com/amikos-tech/chroma-go/pkg/embeddings"

	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/vector"
)

// SearchResult 统一向量检索结果（分数统一为相似度分，越大越相似）。
type SearchResult[DTO any] struct {
	// Hits 命中列表（相似度降序）。
	Hits []vector.Hit[DTO]

	// Total 命中数（Chroma 无总数语义，等于 len(Hits)）。
	Total int64

	// Raw SDK 原始查询结果（供进阶消费 distances 等）。
	Raw chroma.QueryResult
}

// SearchByVector 统一向量检索契约（vector.Query → chroma Query）：
//
//	Vector     查询向量（必填）
//	TopK       召回数（经共享分页器钳制）
//	Filter     chroma 元数据过滤（chroma.WhereFilter / chroma.WhereDocumentFilter）
//	MinScore   相似度下限（换算后过滤）
//
// 分数语义：Chroma 返回距离（度量由集合 HNSW 空间决定），换算规则与
// vector.DistanceToScore 一致——cosine: score = 1 - d；l2: 1/(1+d)；
// ip（内积距离，d = -score）: score = -d。
func (r *Repository[DTO, ENTITY]) SearchByVector(ctx context.Context, q *vector.Query) (*SearchResult[DTO], error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if q == nil || len(q.Vector) == 0 {
		return nil, fmt.Errorf("%w: query vector is empty", ErrInvalidVectorQuery)
	}

	topK := q.TopK
	if topK <= 0 {
		topK = paginator.DefaultMaxLimit
	}
	if paginator.MaxLimit > 0 && topK > paginator.MaxLimit {
		topK = paginator.MaxLimit
	}

	// 租户行级强制 + 调用方过滤
	where, whereDoc, err := r.resolveFilters(ctx, q)
	if err != nil {
		return nil, err
	}

	res, err := r.client.QueryByVectors(ctx, r.collection, [][]float32{q.Vector}, topK, where, whereDoc)
	if err != nil {
		log.Error(ctx, fmt.Sprintf("search by vector failed: %v", err))
		return nil, err
	}

	result := &SearchResult[DTO]{Raw: res}
	result.Hits, result.Total, err = r.decodeQueryGroups(ctx, res, q)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// resolveFilters 组装查询过滤器：租户注入 + 调用方过滤（元数据/文档两通道）。
func (r *Repository[DTO, ENTITY]) resolveFilters(ctx context.Context, q *vector.Query) (chroma.WhereFilter, chroma.WhereDocumentFilter, error) {
	// 租户行级强制：tenant-scoped 实体缺 ViewerContext → fail-closed
	tw, err := InjectTenantWhere[ENTITY](ctx, nil)
	if err != nil {
		return nil, nil, err
	}

	var where chroma.WhereFilter
	var whereDoc chroma.WhereDocumentFilter
	switch f := q.Filter.(type) {
	case nil:
	case chroma.WhereFilter:
		where = f
	case chroma.WhereDocumentFilter:
		whereDoc = f
	default:
		return nil, nil, fmt.Errorf("%w: unsupported filter type %T (use chroma.WhereFilter/WhereDocumentFilter)", ErrInvalidVectorQuery, q.Filter)
	}
	if tw != nil {
		where = mergeWhere(tw, where)
	}
	return where, whereDoc, nil
}

// decodeQueryGroups 解码查询结果分组（单查询向量 → 首组），逐条换算分数并校验租户。
func (r *Repository[DTO, ENTITY]) decodeQueryGroups(ctx context.Context, res chroma.QueryResult, q *vector.Query) ([]vector.Hit[DTO], int64, error) {
	idGroups := res.GetIDGroups()
	docGroups := res.GetDocumentsGroups()
	mdGroups := res.GetMetadatasGroups()
	distGroups := res.GetDistancesGroups()
	if len(idGroups) == 0 {
		return []vector.Hit[DTO]{}, 0, nil
	}

	ids := idGroups[0]
	docs := firstDocs(docGroups)
	mds := firstMds(mdGroups)
	dists := firstDists(distGroups)

	hits := make([]vector.Hit[DTO], 0, len(ids))
	for i := 0; i < len(ids); i++ {
		var distance float64
		if i < len(dists) {
			distance = float64(dists[i])
		}
		score := vector.DistanceToScore(distanceToScoreMetric(r.metric), distance)
		if q.MinScore > 0 && score < q.MinScore {
			continue
		}

		text := ""
		var md map[string]any
		if i < len(docs) && docs[i] != nil {
			text = docs[i].ContentString()
		}
		if i < len(mds) && mds[i] != nil {
			md = metadataToMap(mds[i])
		}

		ent, err := decodeEntity[ENTITY](string(ids[i]), text, md, nil)
		if err != nil {
			return nil, 0, err
		}
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
			return nil, 0, err
		}

		hits = append(hits, vector.Hit[DTO]{
			Score: score,
			Value: *r.mapper.ToDTO(ent),
		})
	}
	return hits, int64(len(hits)), nil
}

// firstDocs / firstMds / firstDists 空安全分组取值。
func firstDocs(groups []chroma.Documents) chroma.Documents {
	if len(groups) > 0 {
		return groups[0]
	}
	return nil
}

func firstMds(groups []chroma.DocumentMetadatas) chroma.DocumentMetadatas {
	if len(groups) > 0 {
		return groups[0]
	}
	return nil
}

func firstDists(groups []embeddings.Distances) embeddings.Distances {
	if len(groups) > 0 {
		return groups[0]
	}
	return nil
}

// distanceToScoreMetric 把统一度量映射为 vector.DistanceToScore 的度量参数。
func distanceToScoreMetric(metric vector.DistanceMetric) vector.DistanceMetric {
	switch metric {
	case vector.MetricEuclidean:
		return vector.MetricEuclidean
	case vector.MetricDotProduct:
		return vector.MetricDotProduct
	default:
		return vector.MetricCosine
	}
}

// mergeWhere 合并租户谓词与调用方过滤（And；无调用方过滤时直接返回租户谓词）。
func mergeWhere(tenant chroma.WhereFilter, caller chroma.WhereFilter) chroma.WhereFilter {
	if tenant == nil {
		return caller
	}
	if caller == nil {
		return tenant
	}
	return chroma.And(tenant.(chroma.WhereClause), caller.(chroma.WhereClause))
}
