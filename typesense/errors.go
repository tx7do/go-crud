package typesense

import (
	"encoding/json"
	stderrors "errors"
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"

	sdk "github.com/typesense/typesense-go/v4/typesense"
)

var (
	// ErrClientNotInitialized 客户端未初始化（零值/注入了 nil SDK 客户端）。
	ErrClientNotInitialized = errors.Internal("CLIENT_NOT_INITIALIZED")

	// ErrRequestFailed 请求 Typesense 服务失败（网络/HTTP 层）。
	ErrRequestFailed = errors.Internal("REQUEST_FAILED")

	// ErrIndexNotFound 指定集合不存在。
	ErrIndexNotFound = errors.Internal("INDEX_NOT_FOUND")

	// ErrIndexAlreadyExists 创建已存在的集合。
	ErrIndexAlreadyExists = errors.Internal("INDEX_ALREADY_EXISTS")

	// ErrCreateIndex 创建集合失败。
	ErrCreateIndex = errors.Internal("CREATE_INDEX_FAILED")

	// ErrDeleteIndex 删除集合失败。
	ErrDeleteIndex = errors.Internal("DELETE_INDEX_FAILED")

	// ErrDocumentNotFound 文档不存在（含按过滤器取回无命中）。
	ErrDocumentNotFound = errors.Internal("DOCUMENT_NOT_FOUND")

	// ErrUnmarshalResponse 响应解码失败。
	ErrUnmarshalResponse = errors.Internal("UNMARSHAL_RESPONSE_FAILED")

	// ErrInsertDocument 文档写入失败（Create 冲突为 ErrDocumentConflict）。
	ErrInsertDocument = errors.Internal("INSERT_DOCUMENT_FAILED")

	// ErrBatchInsertDocument 批量写入失败（部分条目失败时携带计数）。
	ErrBatchInsertDocument = errors.Internal("BATCH_INSERT_DOCUMENT_FAILED")

	// ErrGetDocument 单文档读取失败。
	ErrGetDocument = errors.Internal("GET_DOCUMENT_FAILED")

	// ErrSearchDocument 检索失败。
	ErrSearchDocument = errors.Internal("SEARCH_DOCUMENT_FAILED")

	// ErrUpdateDocument 文档更新失败。
	ErrUpdateDocument = errors.Internal("UPDATE_DOCUMENT_FAILED")

	// ErrDeleteDocument 文档删除失败。
	ErrDeleteDocument = errors.Internal("DELETE_DOCUMENT_FAILED")

	// ErrDocumentConflict 写入文档与既有主键冲突（Create 语义）。
	ErrDocumentConflict = errors.Internal("DOCUMENT_CONFLICT")

	// ErrInvalidRequest 请求参数非法（nil 请求体、空过滤器删除等）。
	ErrInvalidRequest = errors.BadRequest("INVALID_REQUEST")

	// ErrInvalidFilter 过滤表达式非法（语法错误、字段未声明 index 等）。
	ErrInvalidFilter = errors.BadRequest("INVALID_FILTER")

	// ErrTaskFailed Typesense 写入同步完成，无任务语义；占位以保持与
	// meilisearch 模块哨兵命名对齐（不会返回）。
	ErrTaskFailed = errors.Internal("TASK_FAILED")
)

// apiResponse 服务端错误响应体（{"message": "..."}）。
type apiResponse struct {
	Message string `json:"message"`
}

// wrapError 把底层 SDK 错误转换为模块哨兵错误，保留原始信息。
//
// Typesense 高层 SDK 把非 2xx 统一包为 *sdk.HTTPError{Status, Body}；
// 映射规则：
//   - 404 → fallbackNotFound（调用方按场景传 ErrDocumentNotFound / ErrIndexNotFound）
//   - 409 → ErrDocumentConflict
//   - 其余 → fallback（fmt.Errorf("%w: %s") 包装，errors.Is 仍可命中哨兵）
func wrapError(err error, fallback, fallbackNotFound error) error {
	if err == nil {
		return nil
	}

	var httpErr *sdk.HTTPError
	if stderrors.As(err, &httpErr) {
		detail := httpErrorMessage(httpErr)
		switch httpErr.Status {
		case 404:
			return fmt.Errorf("%w: %s", fallbackNotFound, detail)
		case 409:
			return fmt.Errorf("%w: %s", ErrDocumentConflict, detail)
		case 400:
			return fmt.Errorf("%w: %s", ErrInvalidFilter, detail)
		}
		return fmt.Errorf("%w: %s", fallback, detail)
	}

	if fallback == nil {
		return err
	}
	return fmt.Errorf("%w: %v", fallback, err)
}

// httpErrorMessage 从 HTTPError 响应体解析服务端错误消息。
func httpErrorMessage(httpErr *sdk.HTTPError) string {
	if httpErr == nil {
		return "unknown error"
	}
	var resp apiResponse
	if err := json.Unmarshal(httpErr.Body, &resp); err == nil && strings.TrimSpace(resp.Message) != "" {
		return resp.Message
	}
	body := strings.TrimSpace(string(httpErr.Body))
	if body == "" {
		return fmt.Sprintf("http status %d", httpErr.Status)
	}
	if len(body) > 512 {
		body = body[:512]
	}
	return body
}

// isNotFoundErr 判断错误是否为「集合/文档不存在」（HTTP 404）。
func isNotFoundErr(err error) bool {
	var httpErr *sdk.HTTPError
	if !stderrors.As(err, &httpErr) {
		return false
	}
	return httpErr.Status == 404
}
