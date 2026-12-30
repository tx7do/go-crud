package pagination

import (
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
	"github.com/tx7do/go-crud/typesense/expr"
	"github.com/tx7do/go-crud/typesense/query"
)

// TokenPaginator 基于 Token 的游标分页器（Typesense 版）。
// 复用共享的 HMAC 签名 token codec，以 `id:>last_id` keyset 谓词续页。
//
// ⚠️ id 是 Typesense 保留的字符串主键字段，`id:>` 按字典序比较：
// 数值主键请以定长零填充形式写入 id（如 %020d），否则深翻页可能漏行/重复；
// 不满足该前提时请改用 offset/page 分页（见 README 局限与边界）。
type TokenPaginator struct {
	impl shared.Paginator
}

func NewTokenPaginator() *TokenPaginator {
	return &TokenPaginator{
		impl: paginator.NewTokenPaginatorWithDefault(),
	}
}

// BuildClause 根据传入 token/pageSize 更新状态并将 keyset 谓词/limit 设置到 query.Builder。
// 若 pageSize <= 0 则返回原 builder。若 token 无法解析则仅设置 limit。
func (p *TokenPaginator) BuildClause(builder *query.Builder, token string, pageSize int) *query.Builder {
	impl := paginator.NewTokenPaginatorWithDefault().
		WithToken(token).
		WithSize(pageSize)

	size := impl.Size()
	if size <= 0 {
		return builder
	}

	// 无 token：首页，仅设置 limit
	if token == "" {
		builder.SetLimit(int64(size))
		return builder
	}

	lastID, ok := shared.VerifyAndDecode(token, shared.TokenSecret())
	if !ok {
		builder.SetLimit(int64(size))
		return builder
	}

	// keyset 谓词经 Where 合并（避免覆盖注入的租户/用户过滤条件）
	builder.Where(expr.GreaterThan("id", lastID))
	builder.SetLimit(int64(size))
	return builder
}
