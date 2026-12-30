// Package nebula 基于 [NebulaGraph](https://nebula-graph.com.cn) v3 的图数据库
// 访问层封装（官方 Go 客户端 github.com/vesoft-inc/nebula-go/v3），提供
// 节点 CRUD（tag 即表、VID 即行身份）、属性级多租户与 nGQL 注入防护。
//
// 与 neo4j 模块同级的泛型 DAL 封装：
//
//   - 实体 ↔ 属性转换：json 标签映射 tag 属性（标量字段），"id" 字段即 VID
//     （字符串型；图空间需以 vid_string = true 创建）
//   - nGQL 参数化写入：属性值全量转义（单引号/反斜杠），杜绝 nGQL 注入
//   - 多租户强制（fail-closed）：实体嵌入 nebula/mixin.TenantID 即启用，
//     写入强制覆盖 tenant_id 属性，读取路径客户端校验
//   - executor seam：sessionExecutor 接口（cassandra 模式），离线测试注入
//     记录型替身，无需真实服务端
//
// 前提约定：图空间已由调用方创建（CREATE SPACE ... vid_string = true），
// 本模块不管理 space 生命周期；tag 在首次写入时自动创建（CREATE TAG IF
// NOT EXISTS，属性集以首实体为模板）。
package nebula
