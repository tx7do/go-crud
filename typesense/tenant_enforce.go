package typesense

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/tx7do/go-wind/errors"

	"github.com/tx7do/go-crud/typesense/expr"
	"github.com/tx7do/go-crud/typesense/query"
	"github.com/tx7do/go-crud/viewer"
)

// InjectTenantFilterIntoBuilder 在租户业务视图下向查询构建器注入
// tenant_id 过滤条件。语义与 entgo TenantPrivacy.EvalQuery 一致：
//   - 缺 ViewerContext → ErrMissingViewer（fail-closed）
//   - 平台/系统视图 → 不注入（放行）
//   - 租户业务视图 → 注入 `tenant_id:=<tid>` 条件（Where 与已有条件 && 合并）
//
// 仅当 ENTITY 类型实现 viewer.ScopedModel（嵌入 mixin.TenantID）才注入。
// 前提：集合 schema 已把 tenant_id 声明为可过滤字段（见 schema.go）。
func InjectTenantFilterIntoBuilder[ENTITY any](ctx context.Context, qb *query.Builder) error {
	if qb == nil {
		return nil
	}
	// 类型层检测：ENTITY 是否嵌入了 TenantID mixin（实现 ScopedModel）。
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
	// 合并 tenant_id 谓词进现有条件（Where 保留调用方其余条件）。
	qb.Where(expr.Equal("tenant_id", int64(dec.TenantID)))
	return nil
}

// errTenantMismatch 表示取回文档的租户与当前 Viewer 租户不一致。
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

// hitTenantID 从命中文档中读取 tenant_id 字段（mixin.TenantID 写入的整数；
// JSON 解码后为 float64）。字段缺失、类型不符或负值均视为无租户标识。
func hitTenantID(document map[string]any) (int64, bool) {
	v, ok := document["tenant_id"]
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

// verifyTenantOnHit 校验取回文档的租户与当前 Viewer 一致（读路径纵深防御）。
//
// 与 InjectTenantFilterIntoBuilder 同一三分支语义：
//   - 非 tenant-scoped 实体 → 放行；
//   - 缺 ViewerContext → ErrMissingViewer（fail-closed）；
//   - 平台/系统视图 → 放行；
//   - 租户业务视图 → 文档租户与 Viewer 租户不一致 → errTenantMismatch。
func verifyTenantOnHit[ENTITY any](ctx context.Context, document map[string]any) error {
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
	tid, ok := hitTenantID(document)
	if !ok || tid != dec.TenantID {
		return errTenantMismatch
	}
	return nil
}

// verifyTenantOnInstance 校验已解码实体的租户与当前 Viewer 一致
// （GetByID 直读路径无 Hit 结构，基于 ScopedModel 实例断言）。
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
