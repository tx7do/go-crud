package chroma

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
)

// Repository Chroma 版仓库（泛型，向量数据库方法面——与 qdrant/milvus 模块同级，
// 无统一分页契约）。
//
// 实体约定见 record.go：json "id" 字符串主键、`chroma:"document"` 文本、
// `chroma:"embedding"` 向量、其余标量字段 → 元数据。
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	client     *Client
	collection string
	metric     vector.DistanceMetric // 集合距离度量（分数换算用）
}

func NewRepository[DTO any, ENTITY any](client *Client, collection string, metric vector.DistanceMetric, mapper *mapper.CopierMapper[DTO, ENTITY], logger log.Logger) *Repository[DTO, ENTITY] {
	if logger != nil {
		log.SetLogger(logger)
	}
	return &Repository[DTO, ENTITY]{
		client:     client,
		collection: collection,
		metric:     metric,
		mapper:     mapper,
	}
}

func (r *Repository[DTO, ENTITY]) guard() error {
	if r.client == nil {
		return fmt.Errorf("%w: chroma client is nil", ErrClientNotInitialized)
	}
	if r.collection == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	return nil
}

// Create 写入单条记录（upsert 语义）。
func (r *Repository[DTO, ENTITY]) Create(ctx context.Context, dto *DTO) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if dto == nil {
		return nil, errors.New("dto is nil")
	}

	ent := r.mapper.ToEntity(dto)

	// 租户强制：tenant-scoped 实体在租户业务视图下强制覆盖 tenant_id
	//（语义同 entgo EvalMutation Create）。
	if err := viewer.EnforceOnScopedInstance(ctx, ent); err != nil {
		return nil, err
	}

	if err := r.client.UpsertDocuments(ctx, r.collection, []*ENTITY{ent}); err != nil {
		return nil, wrapError(err, ErrInsertDocument)
	}
	return r.mapper.ToDTO(ent), nil
}

// BatchCreate 批量写入（upsert 语义）。
func (r *Repository[DTO, ENTITY]) BatchCreate(ctx context.Context, dtos []*DTO) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if len(dtos) == 0 {
		return nil, nil
	}

	ents := make([]*ENTITY, 0, len(dtos))
	for _, d := range dtos {
		if d == nil {
			continue
		}
		e := r.mapper.ToEntity(d)
		// 租户强制：每个实体在租户业务视图下强制覆盖 tenant_id。
		if err := viewer.EnforceOnScopedInstance(ctx, e); err != nil {
			return nil, err
		}
		ents = append(ents, e)
	}
	if len(ents) == 0 {
		return nil, nil
	}

	if err := r.client.UpsertDocuments(ctx, r.collection, ents); err != nil {
		return nil, wrapError(err, ErrBatchInsertDocument)
	}

	out := make([]*DTO, 0, len(ents))
	for _, e := range ents {
		out = append(out, r.mapper.ToDTO(e))
	}
	return out, nil
}

// GetByID 按主键直读。
func (r *Repository[DTO, ENTITY]) GetByID(ctx context.Context, id string) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}

	rows, err := r.client.GetDocuments(ctx, r.collection, nil, nil, []string{id}, 1, 0)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: document %q not found", ErrDocumentNotFound, id)
	}
	row := rows[0]

	ent, err := decodeEntity[ENTITY](row.ID, row.Text, row.Metadata, row.Embedding)
	if err != nil {
		return nil, err
	}
	// 按 ID 直读无法服务端过滤租户，此处做等价校验（异租户折叠为未找到）。
	if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
		return nil, foldTenantMismatch(err)
	}
	return r.mapper.ToDTO(ent), nil
}

// List 按元数据/文档过滤取回文档（offset/limit 分页；无排序语义）。
func (r *Repository[DTO, ENTITY]) List(ctx context.Context, expr *paginationV1.FilterExpr, limit, offset int) ([]*DTO, int64, error) {
	if err := r.guard(); err != nil {
		return nil, 0, err
	}
	if limit <= 0 {
		limit = paginator.DefaultMaxLimit
	}

	where, whereDoc, err := r.buildFilter(ctx, expr)
	if err != nil {
		return nil, 0, err
	}

	rows, err := r.client.GetDocuments(ctx, r.collection, where, whereDoc, nil, limit, offset)
	if err != nil {
		return nil, 0, err
	}

	dtos := make([]*DTO, 0, len(rows))
	for _, row := range rows {
		ent, err := decodeEntity[ENTITY](row.ID, row.Text, row.Metadata, row.Embedding)
		if err != nil {
			return nil, 0, err
		}
		// 命中文档租户校验（读路径纵深防御，服务端过滤为主）。
		if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
			return nil, 0, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}

	// Total：无过滤时用集合 Count（精确）；有过滤时 Chroma 无总数语义，返回行数
	total := int64(len(dtos))
	if where == nil && whereDoc == nil {
		if n, err := r.client.CountDocuments(ctx, r.collection); err == nil {
			total = n
		}
	}
	return dtos, total, nil
}

// UpdateByFilter 按过滤条件部分更新。
//
// Chroma 无按过滤更新端点：实现为「过滤命中主键（上限 100 条）→ 按 ID
// 批量部分更新（patch 字段覆盖）」，非原子，见 README 局限。
func (r *Repository[DTO, ENTITY]) UpdateByFilter(ctx context.Context, expr *paginationV1.FilterExpr, patch any) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if patch == nil {
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	}

	where, whereDoc, err := r.buildFilter(ctx, expr)
	if err != nil {
		return nil, err
	}
	if where == nil && whereDoc == nil {
		return nil, fmt.Errorf("%w: update requires a non-empty filter", ErrInvalidRequest)
	}

	patchDoc, err := patchToMap(patch)
	if err != nil {
		return nil, err
	}

	// 命中主键
	rows, err := r.client.GetDocuments(ctx, r.collection, where, whereDoc, nil, paginator.MaxLimit, 0)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: no document matches the query", ErrDocumentNotFound)
	}

	// 构造按 ID 更新文档：全量重写（id/text/metadata/embedding 全携带，
	// patch 覆盖元数据字段）——chroma Update 要求各列数量一致。
	updates := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		doc := make(map[string]any, len(patchDoc)+len(row.Metadata)+3)
		for k, v := range row.Metadata {
			doc[k] = v
		}
		for k, v := range patchDoc {
			doc[k] = v
		}
		doc["id"] = row.ID
		doc[DocumentKey] = row.Text
		updates = append(updates, doc)
	}
	if err := r.client.updateDocumentsFull(ctx, r.collection, updates, rows); err != nil {
		return nil, err
	}

	// 回读
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return r.GetByIDs(ctx, ids)
}

// GetByIDs 按主键列表回读。
func (r *Repository[DTO, ENTITY]) GetByIDs(ctx context.Context, ids []string) ([]*DTO, error) {
	rows, err := r.client.GetDocuments(ctx, r.collection, nil, nil, ids, len(ids), 0)
	if err != nil {
		return nil, err
	}
	dtos := make([]*DTO, 0, len(rows))
	for _, row := range rows {
		ent, err := decodeEntity[ENTITY](row.ID, row.Text, row.Metadata, row.Embedding)
		if err != nil {
			return nil, err
		}
		if err := verifyTenantOnInstance[ENTITY](ctx, ent); err != nil {
			return nil, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, nil
}

// DeleteByFilter 按过滤条件删除（服务端执行），返回删除条数。
func (r *Repository[DTO, ENTITY]) DeleteByFilter(ctx context.Context, expr *paginationV1.FilterExpr) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}

	where, whereDoc, err := r.buildFilter(ctx, expr)
	if err != nil {
		return 0, err
	}
	return r.client.DeleteByFilter(ctx, r.collection, where, whereDoc)
}

// DeleteByID 按主键删除。
func (r *Repository[DTO, ENTITY]) DeleteByID(ctx context.Context, id string) error {
	if err := r.guard(); err != nil {
		return err
	}
	if id == "" {
		return fmt.Errorf("%w: document id is empty", ErrInvalidRequest)
	}
	return r.client.DeleteByIDs(ctx, r.collection, []string{id})
}

// Count 集合文档总数（精确）。
func (r *Repository[DTO, ENTITY]) Count(ctx context.Context) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}
	return r.client.CountDocuments(ctx, r.collection)
}

// buildFilter 组装过滤器：结构化表达式 → where/whereDoc + 租户注入。
func (r *Repository[DTO, ENTITY]) buildFilter(ctx context.Context, expr *paginationV1.FilterExpr) (chroma.WhereFilter, chroma.WhereDocumentFilter, error) {
	if err := r.guard(); err != nil {
		return nil, nil, err
	}

	where, whereDoc, err := NewChromaFilter().BuildWhere(expr)
	if err != nil {
		return nil, nil, err
	}

	// 租户行级强制：注入 tenant_id 谓词（仅 tenant-scoped 实体生效）。
	tw, err := InjectTenantWhere[ENTITY](ctx, where)
	if err != nil {
		return nil, nil, err
	}
	return tw, whereDoc, nil
}

// patchToMap 把 patch 归一为 map[string]any（struct/DTO 经 JSON 序列化中转）。
func patchToMap(patch any) (map[string]any, error) {
	switch t := patch.(type) {
	case nil:
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	case map[string]any:
		return t, nil
	case string:
		var m map[string]any
		if err := json.Unmarshal([]byte(t), &m); err != nil {
			return nil, fmt.Errorf("%w: patch string is not valid JSON: %v", ErrInvalidRequest, err)
		}
		return m, nil
	case []byte:
		var m map[string]any
		if err := json.Unmarshal(t, &m); err != nil {
			return nil, fmt.Errorf("%w: patch bytes is not valid JSON: %v", ErrInvalidRequest, err)
		}
		return m, nil
	default:
		raw, err := json.Marshal(patch)
		if err != nil {
			return nil, fmt.Errorf("%w: patch is not marshalable: %v", ErrInvalidRequest, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("%w: patch must decode to a JSON object: %v", ErrInvalidRequest, err)
		}
		return m, nil
	}
}
