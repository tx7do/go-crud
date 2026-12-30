package pagination

import (
	"github.com/tx7do/go-crud/meilisearch/expr"
	"github.com/tx7do/go-crud/meilisearch/query"
	shared "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// TokenPaginator 基于 Token 的游标分页器（Meilisearch 版）。
// 复用共享的 HMAC 签名 token codec，以 `id > last_id` keyset 谓词续页。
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
