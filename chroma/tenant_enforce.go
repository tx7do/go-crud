package chroma

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/tx7do/go-wind/errors"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	"github.com/tx7do/go-crud/viewer"
)

// InjectTenantWhere 在租户业务视图下向元数据过滤器注入 tenant_id 匹配条件。
// 语义与 entgo TenantPrivacy.EvalQuery 一致：
//   - 缺 ViewerContext → ErrMissingViewer（fail-closed）
//   - 平台/系统视图 → 不注入（放行）
//   - 租户业务视图 → 注入 tenant_id == tid 条件（与调用方过滤 And 合并）
//
// 仅当 ENTITY 类型实现 viewer.ScopedModel（嵌入 mixin.TenantID）才注入。
// 前提：tenant_id 是元数据字段（mixin.TenantID 写入的 int64）。
func InjectTenantWhere[ENTITY any](ctx context.Context, caller chroma.WhereFilter) (chroma.WhereFilter, error) {
	// 类型层检测：ENTITY 是否嵌入了 TenantID mixin（实现 ScopedModel）。
	if !viewer.IsTenantScopedType[ENTITY]() {
		return caller, nil
	}
	dec, err := viewer.EnforceTenant(ctx)
	if err != nil {
		return nil, err
	}
	if !dec.Enforce {
		return caller, nil
	}

	tenantCond := chroma.EqInt("tenant_id", int(dec.TenantID))
	if caller == nil {
		return tenantCond, nil
	}
	return chroma.And(tenantCond, caller.(chroma.WhereClause)), nil
}

// errTenantMismatch 表示取回记录的租户与当前 Viewer 租户不一致。
// 不导出：单条读路径对外语义统一折叠为 ErrDocumentNotFound（未找到），
// 避免存在性泄露；列表/检索路径直接上抛（fail-closed，提示数据不一致）。
var errTenantMismatch = errors.PermissionDenied("TENANT_MISMATCH")

// foldTenantMismatch 把租户不一致错误折叠为 ErrDocumentNotFound（单条读路径）。
func foldTenantMismatch(err error) error {
	if err == nil || !stderrors.Is(err, errTenantMismatch) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrDocumentNotFound, errTenantMismatch)
}

// metadataTenantID 从元数据 map 中读取 tenant_id 字段（JSON 解码后为 float64）。
// 字段缺失、类型不符或负值均视为无租户标识。
func metadataTenantID(metadata map[string]any) (int64, bool) {
	v, ok := metadata["tenant_id"]
	if !ok || v == nil {
		return 0, false
	}
	switch t := v.(type) {
	case float64:
		tid := int64(t)
		if tid < 0 {
			return 0, false
		}
		return tid, true
	case int64:
		if t < 0 {
			return 0, false
		}
		return t, true
	case int:
		if t < 0 {
			return 0, false
		}
		return int64(t), true
	}
	return 0, false
}

// verifyTenantOnMetadata 校验取回记录的元数据租户与当前 Viewer 一致（读路径纵深防御）。
func verifyTenantOnMetadata[ENTITY any](ctx context.Context, metadata map[string]any) error {
	if !viewer.IsTenantScopedType[ENTITY]() {
		return nil
	}
	dec, err := viewer.EnforceTenant(ctx)
	if err != nil {
		return err
	}
	if !dec.Enforce {
		return nil
	}
	tid, ok := metadataTenantID(metadata)
	if !ok || tid != dec.TenantID {
		return errTenantMismatch
	}
	return nil
}

// verifyTenantOnInstance 校验已解码实体的租户与当前 Viewer 一致。
func verifyTenantOnInstance[ENTITY any](ctx context.Context, ent *ENTITY) error {
	if !viewer.IsTenantScopedType[ENTITY]() || ent == nil {
		return nil
	}
	sm, ok := any(ent).(viewer.ScopedModel)
	if !ok {
		return nil
	}
	dec, err := viewer.EnforceTenant(ctx)
	if err != nil {
		return err
	}
	if !dec.Enforce {
		return nil
	}
	tid := sm.GetTenantID()
	if tid == nil || *tid != dec.TenantID {
		return errTenantMismatch
	}
	return nil
}
