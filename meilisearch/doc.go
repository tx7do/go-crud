// Package meilisearch 基于 [Meilisearch](https://www.meilisearch.com) 的搜索引擎
// 访问层封装，提供文档写入（异步任务同步化等待）、全文检索、分页、过滤和排序功能。
//
// 与 entgo / gorm / mongodb 等模块同级的泛型 DAL 封装：
//
//   - Repository[DTO, ENTITY]：统一契约的 CRUD / 分页列表（browse 文档端点，精确 Total）
//   - SearchWithPaging：全文检索扩展 API（q + 结构化过滤 + 高亮 + Facet）
//   - Settings：filterable / sortable / searchable 等索引设置（过滤排序的前置条件）
//   - 租户行级强制：viewer 上下文驱动，缺身份 fail-closed
//
// 底层官方 SDK：github.com/meilisearch/meilisearch-go（ServiceManager / IndexManager
// 均为接口，测试可整体伪造，见 fakeclient_test.go）。
package meilisearch
