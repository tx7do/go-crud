package nebula

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/tx7do/go-wind/errors"

	"github.com/tx7do/go-crud/viewer"
)

// InjectTenantProperty 在租户业务视图下向属性 map 强制覆盖 tenant_id
// （Create/BatchCreate 写路径；语义同 entgo EvalMutation Create）。
func InjectTenantProperty[ENTITY any](ctx context.Context, props map[string]any) error {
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
	props["tenant_id"] = int64(dec.TenantID)
	return nil
}

// InjectTenantSetClause 在 UPDATE SET 子句中注入 tenant_id = N（租户业务视图）。
// 返回追加后的 SET 片段列表（调用方拼接）。
func InjectTenantSetClause[ENTITY any](ctx context.Context, setClauses []string) ([]string, error) {
	if !viewer.IsTenantScopedType[ENTITY]() {
		return setClauses, nil
	}
	dec, err := viewer.EnforceTenant(ctx)
	if err != nil {
		return nil, err
	}
	if !dec.Enforce {
		return setClauses, nil
	}
	return append(setClauses, "tenant_id = "+fmt.Sprint(dec.TenantID)), nil
}

// InjectTenantWhereClause 在 LOOKUP WHERE 子句中注入 tenant_id == N（租户业务视图）。
// nGQL 比较相等运算符为 ==，与 UPDATE SET 的 = 不同。
func InjectTenantWhereClause[ENTITY any](ctx context.Context, where string) (string, error) {
	if !viewer.IsTenantScopedType[ENTITY]() {
		return where, nil
	}
	dec, err := viewer.EnforceTenant(ctx)
	if err != nil {
		return "", err
	}
	if !dec.Enforce {
		return where, nil
	}
	tenantCond := fmt.Sprintf("tenant_id == %d", dec.TenantID)
	if where == "" {
		return tenantCond, nil
	}
	return fmt.Sprintf("(%s) AND %s", where, tenantCond), nil
}

// errTenantMismatch 表示取回节点的属性租户与当前 Viewer 租户不一致。
// 不导出：单条读路径对外语义统一折叠为 ErrDocumentNotFound（未找到），
// 避免存在性泄露。
var errTenantMismatch = errors.PermissionDenied("TENANT_MISMATCH")

// foldTenantMismatch 把租户不一致错误折叠为 ErrDocumentNotFound（单条读路径）。
func foldTenantMismatch(err error) error {
	if err == nil || !stderrors.Is(err, errTenantMismatch) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrDocumentNotFound, errTenantMismatch)
}

// propsTenantID 从属性 map 中读取 tenant_id（JSON 解码后为 float64/int64）。
// 字段缺失、类型不符或负值均视为无租户标识。
func propsTenantID(props map[string]any) (int64, bool) {
	v, ok := props["tenant_id"]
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

// verifyTenantOnProps 校验取回节点的属性租户与当前 Viewer 一致（读路径纵深防御）。
func verifyTenantOnProps[ENTITY any](ctx context.Context, props map[string]any) error {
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
	tid, ok := propsTenantID(props)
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
