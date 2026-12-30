// Package typesense 基于 [Typesense](https://typesense.org) 的搜索引擎
// 访问层封装，提供文档写入（同步语义）、全文检索、分页、过滤和排序功能。
//
// 与 entgo / gorm / mongodb / meilisearch 等模块同级的泛型 DAL 封装：
//
//   - Repository[DTO, ENTITY]：统一契约的 CRUD / 分页列表（搜索端点 q=""，
//     Found 为精确总数）；原生按过滤更新 / 按过滤删除
//   - SearchWithPaging：全文检索扩展 API（q + query_by + 高亮 + Facet）
//   - Schema：Typesense 是 schema-first（建集合需声明字段类型），见 schema.go
//   - 租户行级强制：viewer 上下文驱动，缺身份 fail-closed
//
// 底层官方 SDK：github.com/typesense/typesense-go/v4（高层 CollectionInterface /
// DocumentsInterface 与低层 APIClientInterface 均为接口，测试可通过 WithAPIClient
// 整体伪造）。Typesense 写入是同步操作（无异步任务），与 meilisearch 模块的
// 任务等待语义不同。
package typesense
