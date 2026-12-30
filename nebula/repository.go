package nebula

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	nebula "github.com/vesoft-inc/nebula-go/v3"

	"github.com/tx7do/go-crud/viewer"
)

// Query 原生查询条件：nGQL WHERE 片段与可选 LIMIT。
// 片段由调用方保证参数安全（字面量应经 QuoteString / FormatValue 转义）。
type Query struct {
	Where string
	Limit int
}

// Repository NebulaGraph 版仓库（泛型，图数据库方法面——与 neo4j 模块同级，
// 无统一分页契约）。
//
// tag 即表、VID 即行身份（json "id" 字符串字段；图空间需 vid_string = true）。
// 首次写入自动 CREATE TAG IF NOT EXISTS（属性集以首实体为模板并缓存）。
type Repository[DTO any, ENTITY any] struct {
	mapper *mapper.CopierMapper[DTO, ENTITY]

	client *Client
	tag    string
}

func NewRepository[DTO any, ENTITY any](client *Client, tag string, mapper *mapper.CopierMapper[DTO, ENTITY], logger log.Logger) *Repository[DTO, ENTITY] {
	if logger != nil {
		log.SetLogger(logger)
	}
	return &Repository[DTO, ENTITY]{
		client: client,
		tag:    tag,
		mapper: mapper,
	}
}

func (r *Repository[DTO, ENTITY]) guard() error {
	if r.client == nil {
		return fmt.Errorf("%w: nebula client is nil", ErrClientNotInitialized)
	}
	if r.tag == "" {
		return fmt.Errorf("%w: tag name is empty", ErrInvalidRequest)
	}
	return nil
}

// exec 经客户端执行 nGQL（支持注入 executor seam）。
func (r *Repository[DTO, ENTITY]) exec(ctx context.Context, stmt string, params map[string]any) (*nebula.ResultSet, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if r.client.exec != nil {
		return r.client.exec.Execute(ctx, stmt, params)
	}
	return r.client.Execute(ctx, stmt, params)
}

// ensureTag 首次写入前自动创建 tag（进程内缓存；CREATE TAG IF NOT EXISTS 幂等）。
func (r *Repository[DTO, ENTITY]) ensureTag(ctx context.Context, schema *tagSchema) error {
	if r.client.createdTags[r.tag] {
		return nil
	}
	if _, err := r.exec(ctx, schema.CreateStatement(), nil); err != nil {
		return err
	}
	r.client.createdTags[r.tag] = true
	return nil
}

// Create 写入单个节点（INSERT VERTEX；同 VID 覆盖——insert 语义）。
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

	vid, props, err := encodeEntity(ent)
	if err != nil {
		return nil, err
	}
	if err := InjectTenantProperty[ENTITY](ctx, props); err != nil {
		return nil, err
	}

	schema, err := buildTagSchema[ENTITY](r.tag)
	if err != nil {
		return nil, err
	}
	if err := r.ensureTag(ctx, schema); err != nil {
		return nil, wrapError(err, ErrInsertDocument)
	}

	if _, err := r.exec(ctx, schema.InsertStatement(vid, props), nil); err != nil {
		log.Error(ctx, fmt.Sprintf("insert vertex failed: %v", err))
		return nil, wrapError(err, ErrInsertDocument)
	}
	return r.mapper.ToDTO(ent), nil
}

// BatchCreate 批量写入节点（单条 INSERT 多组 VALUES）。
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

	type item struct {
		vid   string
		props map[string]any
	}
	items := make([]item, 0, len(ents))
	for _, e := range ents {
		vid, props, err := encodeEntity(e)
		if err != nil {
			return nil, err
		}
		if err := InjectTenantProperty[ENTITY](ctx, props); err != nil {
			return nil, err
		}
		items = append(items, item{vid: vid, props: props})
	}

	schema, err := buildTagSchema[ENTITY](r.tag)
	if err != nil {
		return nil, err
	}
	if err := r.ensureTag(ctx, schema); err != nil {
		return nil, wrapError(err, ErrBatchInsertDocument)
	}

	// 单条语句多组 VALUES（nGQL 批量写法）
	var b strings.Builder
	b.WriteString("INSERT VERTEX ")
	b.WriteString(QuoteIdent(r.tag))
	b.WriteString(" (")
	b.WriteString(strings.Join(schema.quotedNames(), ", "))
	b.WriteString(") VALUES ")
	for i, it := range items {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(QuoteVID(it.vid))
		b.WriteString(":(")
		for j, name := range schema.Names {
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString(FormatValue(it.props[name]))
		}
		b.WriteString(")")
	}
	if _, err := r.exec(ctx, b.String(), nil); err != nil {
		log.Error(ctx, fmt.Sprintf("batch insert vertices failed: %v", err))
		return nil, wrapError(err, ErrBatchInsertDocument)
	}

	out := make([]*DTO, 0, len(ents))
	for _, e := range ents {
		out = append(out, r.mapper.ToDTO(e))
	}
	return out, nil
}

// GetByID 按 VID 直读节点属性（FETCH PROP；无命中 → ErrDocumentNotFound）。
// 视图校验：tenant-scoped 实体缺 ViewerContext fail-closed，异租户折叠未找到。
func (r *Repository[DTO, ENTITY]) GetByID(ctx context.Context, vid string) (*DTO, error) {
	dtos, err := r.GetByIDs(ctx, []string{vid})
	if err != nil {
		return nil, foldTenantMismatch(err)
	}
	if len(dtos) == 0 {
		return nil, fmt.Errorf("%w: vertex %q not found", ErrDocumentNotFound, vid)
	}
	return dtos[0], nil
}

// GetByIDs 按 VID 列表批量直读（FETCH PROP 多 VID；返回按命中顺序）。
// 异租户节点被静默过滤，避免存在性泄露。
func (r *Repository[DTO, ENTITY]) GetByIDs(ctx context.Context, vids []string) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if len(vids) == 0 {
		return nil, nil
	}

	// 租户 fail-closed 前置检查（FETCH 无法服务端过滤租户属性）
	if viewer.IsTenantScopedType[ENTITY]() {
		if _, err := viewer.EnforceTenant(ctx); err != nil {
			return nil, err
		}
	}

	vidLits := make([]string, 0, len(vids))
	for _, vid := range vids {
		if vid == "" {
			return nil, fmt.Errorf("%w: vertex id is empty", ErrInvalidRequest)
		}
		vidLits = append(vidLits, QuoteVID(vid))
	}
	stmt := fmt.Sprintf("FETCH PROP ON %s %s YIELD properties(vertex) AS props, id(vertex) AS vid",
		QuoteIdent(r.tag), strings.Join(vidLits, ", "))

	rs, err := r.exec(ctx, stmt, nil)
	if err != nil {
		log.Error(ctx, fmt.Sprintf("fetch vertices failed: %v", err))
		return nil, wrapError(err, ErrGetDocument)
	}

	return r.decodeResultRows(ctx, rs)
}

// UpdateByVID 按 VID 部分更新属性（UPDATE VERTEX ON ... SET；patch 标量字段覆盖）。
// 租户视图下先校验节点归属当前租户（防止越权覆写），并在 SET 中强制保留 tenant_id。
func (r *Repository[DTO, ENTITY]) UpdateByVID(ctx context.Context, vid string, patch any) (*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if vid == "" {
		return nil, fmt.Errorf("%w: vertex id is empty", ErrInvalidRequest)
	}
	if patch == nil {
		return nil, fmt.Errorf("%w: patch is nil", ErrInvalidRequest)
	}

	raw, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	var patchMap map[string]any
	if err := json.Unmarshal(raw, &patchMap); err != nil {
		return nil, fmt.Errorf("%w: patch must decode to a JSON object: %v", ErrInvalidRequest, err)
	}
	delete(patchMap, "id")

	// 租户校验：先确认节点存在且归属当前租户，避免盲写覆盖异租户节点。
	if viewer.IsTenantScopedType[ENTITY]() {
		if _, err := r.GetByID(ctx, vid); err != nil {
			return nil, err
		}
	}

	setClauses := make([]string, 0, len(patchMap)+1)
	for _, k := range sortedKeys(patchMap) {
		v := patchMap[k]
		if v == nil {
			continue
		}
		if k == "tenant_id" && viewer.IsTenantScopedType[ENTITY]() {
			continue
		}
		setClauses = append(setClauses, fmt.Sprintf("%s = %s", QuoteIdent(k), FormatValue(v)))
	}
	if len(setClauses) == 0 {
		return nil, fmt.Errorf("%w: patch has no updatable fields", ErrInvalidRequest)
	}

	setClauses, err = InjectTenantSetClause[ENTITY](ctx, setClauses)
	if err != nil {
		return nil, err
	}

	stmt := fmt.Sprintf("UPDATE VERTEX ON %s %s SET %s",
		QuoteIdent(r.tag), QuoteVID(vid), strings.Join(setClauses, ", "))
	if _, err := r.exec(ctx, stmt, nil); err != nil {
		log.Error(ctx, fmt.Sprintf("update vertex failed: %v", err))
		return nil, wrapError(err, ErrUpdateDocument)
	}

	return r.GetByID(ctx, vid)
}

// DeleteByVID 按 VID 删除单个节点（WITH EDGE）。
// 租户视图下校验归属当前租户；未命中或异租户返回 ErrDocumentNotFound。
func (r *Repository[DTO, ENTITY]) DeleteByVID(ctx context.Context, vid string) error {
	if err := r.guard(); err != nil {
		return err
	}
	if vid == "" {
		return fmt.Errorf("%w: vertex id is empty", ErrInvalidRequest)
	}
	deleted, err := r.DeleteByVIDs(ctx, []string{vid})
	if err != nil {
		return err
	}
	if viewer.IsTenantScopedType[ENTITY]() && deleted == 0 {
		return fmt.Errorf("%w: vertex %q not found", ErrDocumentNotFound, vid)
	}
	return nil
}

// DeleteByVIDs 按 VID 列表批量删除节点（DELETE VERTEX ... WITH EDGE）。
// DELETE VERTEX 不支持 WHERE，租户视图下先经 GetByIDs 过滤出归属当前租户的 VID。
func (r *Repository[DTO, ENTITY]) DeleteByVIDs(ctx context.Context, vids []string) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}
	if len(vids) == 0 {
		return 0, nil
	}

	targetVIDs := vids
	if viewer.IsTenantScopedType[ENTITY]() {
		owned, err := r.GetByIDs(ctx, vids)
		if err != nil {
			return 0, err
		}
		targetVIDs = make([]string, 0, len(owned))
		for _, dto := range owned {
			ent := r.mapper.ToEntity(dto)
			vid, _, err := encodeEntity(ent)
			if err != nil {
				return 0, err
			}
			targetVIDs = append(targetVIDs, vid)
		}
		if len(targetVIDs) == 0 {
			return 0, nil
		}
	}

	vidLits := make([]string, 0, len(targetVIDs))
	for _, vid := range targetVIDs {
		if vid == "" {
			return 0, fmt.Errorf("%w: vertex id is empty", ErrInvalidRequest)
		}
		vidLits = append(vidLits, QuoteVID(vid))
	}

	stmt := fmt.Sprintf("DELETE VERTEX %s WITH EDGE", strings.Join(vidLits, ", "))
	if _, err := r.exec(ctx, stmt, nil); err != nil {
		log.Error(ctx, fmt.Sprintf("delete vertices failed: %v", err))
		return 0, wrapError(err, ErrDeleteDocument)
	}
	return int64(len(targetVIDs)), nil
}

// Query 按 WHERE 条件查询节点（LOOKUP ON <tag>；依赖服务端已创建 tag 索引）。
// 租户视图下自动注入 tenant_id == N 谓词，并在解码后做客户端纵深校验。
func (r *Repository[DTO, ENTITY]) Query(ctx context.Context, q *Query) ([]*DTO, error) {
	if err := r.guard(); err != nil {
		return nil, err
	}
	if q == nil {
		q = &Query{}
	}

	where, err := InjectTenantWhereClause[ENTITY](ctx, q.Where)
	if err != nil {
		return nil, err
	}

	var b strings.Builder
	b.WriteString("LOOKUP ON ")
	b.WriteString(QuoteIdent(r.tag))
	if where != "" {
		b.WriteString(" WHERE ")
		b.WriteString(where)
	}
	b.WriteString(" YIELD properties(vertex) AS props, id(vertex) AS vid")
	if q.Limit > 0 {
		fmt.Fprintf(&b, " | LIMIT %d", q.Limit)
	}

	rs, err := r.exec(ctx, b.String(), nil)
	if err != nil {
		log.Error(ctx, fmt.Sprintf("lookup vertices failed: %v", err))
		return nil, wrapError(err, ErrSearchDocument)
	}
	return r.decodeResultRows(ctx, rs)
}

// Count 按 WHERE 条件统计节点数（LOOKUP ... | YIELD count(*) AS cnt）。
func (r *Repository[DTO, ENTITY]) Count(ctx context.Context, q *Query) (int64, error) {
	if err := r.guard(); err != nil {
		return 0, err
	}
	if q == nil {
		q = &Query{}
	}

	where, err := InjectTenantWhereClause[ENTITY](ctx, q.Where)
	if err != nil {
		return 0, err
	}

	var b strings.Builder
	b.WriteString("LOOKUP ON ")
	b.WriteString(QuoteIdent(r.tag))
	if where != "" {
		b.WriteString(" WHERE ")
		b.WriteString(where)
	}
	b.WriteString(" YIELD id(vertex) AS vid | YIELD count(*) AS cnt")

	rs, err := r.exec(ctx, b.String(), nil)
	if err != nil {
		log.Error(ctx, fmt.Sprintf("count vertices failed: %v", err))
		return 0, wrapError(err, ErrSearchDocument)
	}
	if rs == nil || rs.GetRowSize() == 0 {
		return 0, nil
	}
	record, err := rs.GetRowValuesByIndex(0)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	cntWrap, err := record.GetValueByColName("cnt")
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	cnt, err := cntWrap.AsInt()
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
	}
	return cnt, nil
}

// Exists 按 WHERE 条件判断节点是否存在。
func (r *Repository[DTO, ENTITY]) Exists(ctx context.Context, q *Query) (bool, error) {
	nq := Query{Limit: 1}
	if q != nil {
		nq.Where = q.Where
	}
	dtos, err := r.Query(ctx, &nq)
	if err != nil {
		return false, err
	}
	return len(dtos) > 0, nil
}

// decodeResultRows 把 props/vid 结果集解码为 DTO 切片，并在租户视图下逐行校验归属。
func (r *Repository[DTO, ENTITY]) decodeResultRows(ctx context.Context, rs *nebula.ResultSet) ([]*DTO, error) {
	if rs == nil || rs.GetRowSize() == 0 {
		return nil, nil
	}

	dtos := make([]*DTO, 0, rs.GetRowSize())
	for i := 0; i < rs.GetRowSize(); i++ {
		record, err := rs.GetRowValuesByIndex(i)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
		}
		propsWrap, err := record.GetValueByColName("props")
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
		}
		vidWrap, err := record.GetValueByColName("vid")
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
		}
		propsMap, err := propsWrap.AsMap()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
		}
		vid, err := vidWrap.AsString()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnmarshalResponse, err)
		}

		props := make(map[string]any, len(propsMap))
		for k, vw := range propsMap {
			props[k] = valueWrapperToAny(vw)
		}

		// 命中节点租户校验（读路径纵深防御，异租户静默过滤避免存在性泄露）。
		if err := verifyTenantOnProps[ENTITY](ctx, props); err != nil {
			if errors.Is(err, errTenantMismatch) {
				continue
			}
			return nil, err
		}

		ent, err := decodeVertex[ENTITY](vid, props)
		if err != nil {
			return nil, err
		}
		dtos = append(dtos, r.mapper.ToDTO(ent))
	}
	return dtos, nil
}

// valueWrapperToAny 把 nebula-go ValueWrapper 转换为 Go 标量值。
func valueWrapperToAny(vw nebula.ValueWrapper) any {
	switch {
	case vw.IsNull(), vw.IsEmpty():
		return nil
	case vw.IsBool():
		v, _ := vw.AsBool()
		return v
	case vw.IsInt():
		v, _ := vw.AsInt()
		return v
	case vw.IsFloat():
		v, _ := vw.AsFloat()
		return v
	case vw.IsString():
		v, _ := vw.AsString()
		return v
	default:
		return vw.String()
	}
}
