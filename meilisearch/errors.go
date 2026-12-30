package meilisearch

import (
	stderrors "errors"
	"fmt"
	"strings"

	"github.com/tx7do/go-wind/errors"

	meilisearch "github.com/meilisearch/meilisearch-go"
)

var (
	// ErrClientNotInitialized 客户端未初始化（零值/注入了 nil SDK 客户端）。
	ErrClientNotInitialized = errors.Internal("CLIENT_NOT_INITIALIZED")

	// ErrRequestFailed 请求 Meilisearch 服务失败（网络/HTTP 层）。
	ErrRequestFailed = errors.Internal("REQUEST_FAILED")

	// ErrIndexNotFound 指定索引不存在。
	ErrIndexNotFound = errors.Internal("INDEX_NOT_FOUND")

	// ErrIndexAlreadyExists 创建已存在的索引。
	ErrIndexAlreadyExists = errors.Internal("INDEX_ALREADY_EXISTS")

	// ErrCreateIndex 创建索引失败。
	ErrCreateIndex = errors.Internal("CREATE_INDEX_FAILED")

	// ErrDeleteIndex 删除索引失败。
	ErrDeleteIndex = errors.Internal("DELETE_INDEX_FAILED")

	// ErrDocumentNotFound 文档不存在（含按过滤器取回无命中）。
	ErrDocumentNotFound = errors.Internal("DOCUMENT_NOT_FOUND")

	// ErrUnmarshalResponse 响应解码失败。
	ErrUnmarshalResponse = errors.Internal("UNMARSHAL_RESPONSE_FAILED")

	// ErrInsertDocument 文档写入失败（任务终态失败或提交失败）。
	ErrInsertDocument = errors.Internal("INSERT_DOCUMENT_FAILED")

	// ErrBatchInsertDocument 批量写入失败。
	ErrBatchInsertDocument = errors.Internal("BATCH_INSERT_DOCUMENT_FAILED")

	// ErrGetDocument 单文档读取失败。
	ErrGetDocument = errors.Internal("GET_DOCUMENT_FAILED")

	// ErrSearchDocument 检索失败。
	ErrSearchDocument = errors.Internal("SEARCH_DOCUMENT_FAILED")

	// ErrUpdateDocument 文档更新失败。
	ErrUpdateDocument = errors.Internal("UPDATE_DOCUMENT_FAILED")

	// ErrDeleteDocument 文档删除失败。
	ErrDeleteDocument = errors.Internal("DELETE_DOCUMENT_FAILED")

	// ErrInvalidRequest 请求参数非法（nil 请求体、空过滤器删除等）。
	ErrInvalidRequest = errors.BadRequest("INVALID_REQUEST")

	// ErrInvalidFilter 过滤表达式非法（语法错误、未配置 filterableAttributes 等）。
	// 过滤算子不支持错误定义在 filter 子包（ErrUnsupportedOperator），避免循环导入。
	ErrInvalidFilter = errors.BadRequest("INVALID_FILTER")

	// ErrTaskFailed 异步任务终态为 failed/canceled。
	ErrTaskFailed = errors.Internal("TASK_FAILED")

	// ErrTaskTimeout 等待任务终态超时（模块 waitTimeout 或调用方 ctx 截止）。
	ErrTaskTimeout = errors.Internal("TASK_TIMEOUT")
)

// wrapError 把底层 SDK 错误转换为模块哨兵错误，保留原始信息。
//
// 映射规则：
//   - HTTP 404 → fallbackNotFound（调用方按场景传 ErrDocumentNotFound / ErrIndexNotFound）
//   - API 错误码 document_not_found / index_not_found / index_already_exists → 对应哨兵
//   - API 错误码 invalid_filter / invalid_search_filter / invalid_document_filter → ErrInvalidFilter
//   - 其余 → fallback（fmt.Errorf("%w: ...") 包装，errors.Is 仍可命中哨兵）
func wrapError(err error, fallback, fallbackNotFound error) error {
	if err == nil {
		return nil
	}

	var mErr *meilisearch.Error
	if stderrors.As(err, &mErr) {
		if mErr.StatusCode == 404 {
			return fmt.Errorf("%w: %s", fallbackNotFound, err.Error())
		}
		switch mErr.APIError.Code {
		case meilisearch.APIErrCodeDocumentNotFound:
			return fmt.Errorf("%w: %s", ErrDocumentNotFound, err.Error())
		case meilisearch.APIErrCodeIndexNotFound:
			return fmt.Errorf("%w: %s", ErrIndexNotFound, err.Error())
		case meilisearch.APIErrCodeIndexAlreadyExists:
			return fmt.Errorf("%w: %s", ErrIndexAlreadyExists, err.Error())
		case meilisearch.APIErrCodeInvalidFilter,
			meilisearch.APIErrCodeInvalidDocumentFilter,
			meilisearch.APIErrCodeInvalidSearchFilter,
			meilisearch.APIErrCodeInvalidSettingsFilterableAttributes,
			meilisearch.APIErrCodeInvalidSettingsSortableAttributes:
			return fmt.Errorf("%w: %s", ErrInvalidFilter, err.Error())
		}
	}

	if fallback == nil {
		return err
	}
	return fmt.Errorf("%w: %v", fallback, err)
}

// taskErrorAPIErrorCode 读取任务终态失败的 API 错误码（非失败或无码返回空串）。
func taskErrorAPIErrorCode(task *meilisearch.Task) meilisearch.APIErrCode {
	if task == nil || task.Status == meilisearch.TaskStatusSucceeded {
		return ""
	}
	return task.Error.Code
}

// taskError 把任务终态转换为模块哨兵错误；成功返回 nil。
func taskError(task *meilisearch.Task) error {
	if task == nil {
		return fmt.Errorf("%w: task is nil", ErrTaskFailed)
	}
	if task.Status == meilisearch.TaskStatusSucceeded {
		return nil
	}
	if task.Status == meilisearch.TaskStatusCanceled {
		return fmt.Errorf("%w: task %d canceled", ErrTaskFailed, task.TaskUID)
	}
	msg := task.Error.Message
	if strings.TrimSpace(msg) == "" {
		msg = string(task.Error.Code)
	}
	return fmt.Errorf("%w: task %d failed: %s", ErrTaskFailed, task.TaskUID, msg)
}
