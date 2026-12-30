package nebula

import (
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"
)

var (
	// ErrClientNotInitialized 客户端未初始化（零值/注入了 nil 连接池）。
	ErrClientNotInitialized = errors.Internal("CLIENT_NOT_INITIALIZED")

	// ErrRequestFailed nGQL 执行失败。
	ErrRequestFailed = errors.Internal("REQUEST_FAILED")

	// ErrIndexNotFound 图空间/集合不存在。
	ErrIndexNotFound = errors.Internal("INDEX_NOT_FOUND")

	// ErrDocumentNotFound 节点不存在（含按过滤器取回无命中）。
	ErrDocumentNotFound = errors.Internal("DOCUMENT_NOT_FOUND")

	// ErrUnmarshalResponse 结果解码失败。
	ErrUnmarshalResponse = errors.Internal("UNMARSHAL_RESPONSE_FAILED")

	// ErrInsertDocument 节点写入失败。
	ErrInsertDocument = errors.Internal("INSERT_DOCUMENT_FAILED")

	// ErrBatchInsertDocument 批量写入失败。
	ErrBatchInsertDocument = errors.Internal("BATCH_INSERT_DOCUMENT_FAILED")

	// ErrGetDocument 单节点读取失败。
	ErrGetDocument = errors.Internal("GET_DOCUMENT_FAILED")

	// ErrUpdateDocument 节点更新失败。
	ErrUpdateDocument = errors.Internal("UPDATE_DOCUMENT_FAILED")

	// ErrDeleteDocument 节点删除失败。
	ErrDeleteDocument = errors.Internal("DELETE_DOCUMENT_FAILED")

	// ErrSearchDocument 查询失败。
	ErrSearchDocument = errors.Internal("SEARCH_DOCUMENT_FAILED")

	// ErrInvalidRequest 请求参数非法。
	ErrInvalidRequest = errors.BadRequest("INVALID_REQUEST")

	// ErrInvalidFilter 过滤表达式非法。
	ErrInvalidFilter = errors.BadRequest("INVALID_FILTER")
)

// wrapError 把底层 SDK 错误转换为模块哨兵错误。
// nebula-go 错误为普通 error（ResultSet.IsSucceed/GetErrorMsg 承载服务端
// 错误），按文本做 NotFound 启发式识别。
func wrapError(err error, fallback error) error {
	if err == nil {
		return nil
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "not existed"),
		strings.Contains(msg, "not exist"),
		strings.Contains(msg, "not found"),
		strings.Contains(msg, "space not found"):
		return fmt.Errorf("%w: %v", ErrIndexNotFound, err)
	}

	if fallback == nil {
		return err
	}
	return fmt.Errorf("%w: %v", fallback, err)
}
