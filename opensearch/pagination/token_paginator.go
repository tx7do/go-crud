package pagination

import (
	"github.com/tx7do/go-crud/pagination"

	"github.com/tx7do/go-crud/opensearch/query"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// TokenPaginator 基于 Token 的分页器（MongoDB 版）
type TokenPaginator struct {
	impl pagination.Paginator
}

func NewTokenPaginator() *TokenPaginator {
	return &TokenPaginator{
		impl: paginator.NewTokenPaginatorWithDefault(),
	}
}

// BuildClause 根据传入 token/pageSize 更新状态并将 filter/limit 设置到 query.Builder。
// 若 pageSize <= 0 则返回原 builder。若 token 无法解析则仅设置 limit。
func (p *TokenPaginator) BuildClause(builder *query.Builder, token string, pageSize int) *query.Builder {
	impl := paginator.NewTokenPaginatorWithDefault().
		WithToken(token).
		WithSize(pageSize)

	size := impl.Size()
	if size <= 0 {
		return builder
	}

	// 无 token 或无法解码时仅设置 size
	if token == "" {
		builder.SetFromSize(0, size)
		return builder
	}

	lastID, ok := pagination.VerifyAndDecode(token, pagination.TokenSecret())
	if !ok {
		builder.SetFromSize(0, size)
		return builder
	}

	// OpenSearch: id > last_id
	builder.SetRange("id", lastID, nil)
	builder.SetFromSize(0, size)
	return builder
}
