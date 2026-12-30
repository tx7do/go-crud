// Package chroma 基于 [Chroma](https://www.trychroma.com) 的向量数据库访问层
// 封装（官方 Go 客户端 github.com/amikos-tech/chroma-go），提供集合管理、
// 文档 CRUD、元数据过滤与统一向量检索契约。
//
// 与 qdrant / milvus / weaviate 等模块同级的泛型 DAL 封装：
//
//   - 实体 ↔ 记录转换：json 标签映射元数据（标量字段）、`chroma:"document"`
//     标签映射文档文本、`chroma:"embedding"` 标签映射向量
//   - 统一向量检索契约：SearchByVector(ctx, *vector.Query) 接入跨引擎的
//     github.com/tx7do/go-crud/vector 契约（分数统一为相似度分，越大越相似）
//   - 结构化元数据过滤：FilterExpr → chroma where（$eq/$gt/$in/$and/$or）
//   - 多租户强制（fail-closed）：实体嵌入 mixin.TenantID 即启用；Chroma 原生
//     tenant/database 为基础设施层隔离，行级隔离经 tenant_id 元数据实现
//
// Chroma 文档模型：每条记录 = 字符串 ID + 文档文本 + 扁平标量元数据
// （string/int64/float64/bool）+ 向量。实体转换约定见 record.go。
package chroma
