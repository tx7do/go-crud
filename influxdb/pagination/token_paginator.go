package pagination

import (
	"fmt"

	"github.com/tx7do/go-crud/influxdb/query"
	"github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/pagination/paginator"
)

// TokenPaginator 基于 Token 的分页器（InfluxDB 版）
type TokenPaginator struct {
	impl pagination.Paginator
}

func NewTokenPaginator() *TokenPaginator {
	return &TokenPaginator{
		impl: paginator.NewTokenPaginatorWithDefault(),
	}
}

// BuildClause 根据传入 token/pageSize 将游标条件与 limit 设置到 query.Builder（无状态，并发安全）。
// 若 pageSize <= 0 则返回原 builder。若 token 为空或无法解码则仅设置 limit。
func (p *TokenPaginator) BuildClause(builder *query.Builder, token string, pageSize int) *query.Builder {
	impl := paginator.NewTokenPaginatorWithDefault().
		WithToken(token).
		WithSize(pageSize)

	size := impl.Size()
	if size <= 0 || builder == nil {
		return builder
	}

	if token == "" {
		builder.Limit(size)
		return builder
	}

	lastID, ok := pagination.VerifyAndDecode(token, pagination.TokenSecret())
	if !ok {
		builder.Limit(size)
		return builder
	}

	builder.WhereFromRaw(fmt.Sprintf("id > %d", lastID))
	builder.Limit(size)
	return builder
}
