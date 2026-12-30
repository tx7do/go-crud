package chroma

import (
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"
)

var (
	// ErrClientNotInitialized 客户端未初始化（零值/注入了 nil SDK 客户端）。
	ErrClientNotInitialized = errors.Internal("CLIENT_NOT_INITIALIZED")

	// ErrRequestFailed 请求 Chroma 服务失败（网络/HTTP 层）。
	ErrRequestFailed = errors.Internal("REQUEST_FAILED")

	// ErrIndexNotFound 集合不存在。
	ErrIndexNotFound = errors.Internal("INDEX_NOT_FOUND")

	// ErrIndexAlreadyExists 集合已存在。
	ErrIndexAlreadyExists = errors.Internal("INDEX_ALREADY_EXISTS")

	// ErrCreateIndex 创建集合失败。
	ErrCreateIndex = errors.Internal("CREATE_INDEX_FAILED")

	// ErrDeleteIndex 删除集合失败。
	ErrDeleteIndex = errors.Internal("DELETE_INDEX_FAILED")

	// ErrDocumentNotFound 文档不存在。
	ErrDocumentNotFound = errors.Internal("DOCUMENT_NOT_FOUND")

	// ErrUnmarshalResponse 响应解码失败。
	ErrUnmarshalResponse = errors.Internal("UNMARSHAL_RESPONSE_FAILED")

	// ErrInsertDocument 文档写入失败。
	ErrInsertDocument = errors.Internal("INSERT_DOCUMENT_FAILED")

	// ErrBatchInsertDocument 批量写入失败。
	ErrBatchInsertDocument = errors.Internal("BATCH_INSERT_DOCUMENT_FAILED")

	// ErrGetDocument 单文档读取失败。
	ErrGetDocument = errors.Internal("GET_DOCUMENT_FAILED")

	// ErrUpdateDocument 文档更新失败。
	ErrUpdateDocument = errors.Internal("UPDATE_DOCUMENT_FAILED")

	// ErrDeleteDocument 文档删除失败。
	ErrDeleteDocument = errors.Internal("DELETE_DOCUMENT_FAILED")

	// ErrSearchDocument 向量检索失败。
	ErrSearchDocument = errors.Internal("SEARCH_DOCUMENT_FAILED")

	// ErrInvalidVectorQuery 向量查询非法（维度不匹配/空向量等）。
	ErrInvalidVectorQuery = errors.BadRequest("INVALID_VECTOR_QUERY")

	// ErrInvalidRequest 请求参数非法。
	ErrInvalidRequest = errors.BadRequest("INVALID_REQUEST")

	// ErrUnsupportedOperator 过滤算子在本模块无 Chroma 对应语义
	//（chroma-go 未暴露 $nin/$exists 构建器等）。
	// 定义于本包（where.go）以免循环导入；根包不重复定义。
)

// wrapError 把底层 SDK 错误转换为模块哨兵错误。
//
// chroma-go 错误为普通 error（无类型化错误码），仅按错误文本做 NotFound
// 启发式识别，其余统一 fallback 包装。
func wrapError(err error, fallback error) error {
	if err == nil {
		return nil
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "not found"),
		strings.Contains(msg, "does not exist"):
		return fmt.Errorf("%w: %v", ErrIndexNotFound, err)
	case strings.Contains(msg, "already exists"):
		return fmt.Errorf("%w: %v", ErrIndexAlreadyExists, err)
	}

	if fallback == nil {
		return err
	}
	return fmt.Errorf("%w: %v", fallback, err)
}

// isNotFoundErr 启发式判断错误是否为「集合/文档不存在」。
// chroma-go 无类型化错误码，按错误文本识别。
func isNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "does not exist")
}
