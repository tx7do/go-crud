<p align="center">
  <h1 align="center">go-crud · 通用数据访问层工具库</h1>
  <p align="center">
    <strong>一套泛型 Repository 接口，统一驾驭 17 种数据存储引擎</strong>
  </p>
  <p align="center">
    <em>让数据操作不再是重复劳动，让每一行代码都聚焦业务价值</em>
  </p>
</p>

<p align="center">
  <a href="README_zh.md">中文</a> · <a href="README.md">English</a> · <a href="README_ja.md">日本語</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.24+-00ADD8?style=flat-square&logo=Go" alt="Go Version" />
  <img src="https://img.shields.io/badge/License-MIT-green?style=flat-square" alt="License" />
  <img src="https://img.shields.io/badge/PRs-Welcome-brightgreen?style=flat-square" alt="PRs Welcome" />
  <img src="https://pkg.go.dev/badge/github.com/tx7do/go-crud.svg" alt="Go Reference" />
  <a href="https://codecov.io/gh/tx7do/go-crud"><img src="https://codecov.io/gh/tx7do/go-crud/graph/badge.svg?token=UJ6GE6WMNE" alt="codecov" /></a>
</p>

---

## 项目亮点

- **统一数据访问层**：一套泛型 Repository 接口，覆盖 GORM、Ent、MongoDB、ClickHouse、Apache Doris、Elasticsearch、OpenSearch、Meilisearch、Typesense、Chroma、Qdrant、Milvus、Weaviate、Neo4j、NebulaGraph、InfluxDB、Cassandra 十七大数据引擎，告别重复 Boilerplate
- **三种分页策略**：Offset / Page / Token 三种分页模式，从传统 Web 分页到无限滚动，全场景覆盖
- **结构化过滤引擎**：28 种操作符，支持 AND/OR 多层嵌套，同时兼容 JSON 与 Google AIP 两种过滤语法，参数化查询杜绝 SQL 注入
- **Protocol Buffers 契约**：基于 Protobuf 定义标准化的分页、过滤、排序协议，天然适配 gRPC 微服务架构，接口即文档
- **Redis 缓存层**：内置 Cache-Aside 模式与 SingleFlight 防击穿机制，一行代码开启缓存，保护后端数据库
- **审计日志**：统一的 Auditor 接口，Context 注入、全链路操作追溯与数据变更记录
- **数据权限控制**：Viewer 上下文支持多租户隔离、五级数据范围（SELF / UNIT / USER / ALL / NONE），精细化的行级权限
- **完全类型安全**：基于 Go 1.24+ 泛型，DTO ↔ Entity 双向映射，编译时即可捕获类型错误
- **Upsert 支持**：GORM / ClickHouse / Doris 原生支持 Upsert（INSERT ON CONFLICT），冲突自动更新
- **树形查询**：Ent 模块内置树形结构组装，自动根据 ParentID 构建层级关系

---

## 支持的数据引擎

| 引擎 | 类型 | 状态 | 适用场景 |
|------|------|:----:|----------|
| [GORM](./gorm) | 关系型 ORM | ✅ | MySQL、PostgreSQL、SQLite、SQL Server 等主流关系型数据库 |
| [Ent](./entgo) | 关系型 ORM (Code Gen) | ✅ | MySQL、PostgreSQL、SQLite，编译时类型安全，Facebook 开源 |
| [MongoDB](./mongodb) | 文档数据库 | ✅ | 半结构化数据、灵活 Schema、内容管理 |
| [ClickHouse](./clickhouse) | 列式 OLAP | ✅ | 海量日志分析、指标聚合、用户行为分析、实时数仓 |
| [Apache Doris](./doris) | 列式 OLAP | ✅ | 实时 BI 报表、交互式分析、Stream Load 高速写入 |
| [Elasticsearch](./elasticsearch) | 搜索引擎 | ✅ | 全文检索、日志分析、高亮搜索、聚合分析 |
| [OpenSearch](./opensearch) | 搜索引擎 | ✅ | Elasticsearch 开源替代、向量检索、安全分析 |
| [Meilisearch](./meilisearch) | 搜索引擎 | ✅ | 开箱即用全文检索、高亮搜索、Facet 分布、异步任务同步化 |
| [Typesense](./typesense) | 搜索引擎 | ✅ | 容错优先全文检索、schema-first、原生按过滤更新/删除 |
| [Chroma](./chroma) | 向量数据库 | ✅ | AI 原生向量检索、文档+元数据混合过滤、多租户行级隔离 |
| [Qdrant](./qdrant) | 向量数据库 | ✅ | RAG 检索、语义搜索、推荐召回、多租户向量隔离 |
| [Milvus](./milvus) | 向量数据库 | ✅ | RAG 检索、语义搜索、推荐召回、多租户向量隔离 |
| [Weaviate](./weaviate) | 向量数据库 | ✅ | RAG 检索、语义搜索、多租户向量隔离（GraphQL 检索） |
| [Neo4j](./neo4j) | 图数据库 | ✅ | 节点 CRUD、属性级多租户（label 即表、element id 即行身份） |
| [NebulaGraph](./nebula) | 图数据库 | ✅ | 节点 CRUD、属性级多租户（tag 即表、VID 即行身份） |
| [InfluxDB](./influxdb) | 时序数据库 | ✅ | IoT 监控、DevOps 指标、时序数据分析 |
| [Cassandra](./cassandra) | 宽列数据库 | ✅ | 高可用写入、跨数据中心复制、行级多租户（ScyllaDB 直连兼容） |

### 兼容生态

以下引擎经兼容协议直接复用现有模块，无需新增依赖：

| 兼容引擎 | 复用模块 | 说明 |
|----------|----------|------|
| TiDB / OceanBase | GORM | MySQL 线协议兼容 |
| CockroachDB / YugabyteDB / openGauss / 人大金仓 | GORM | PostgreSQL 线协议兼容 |
| 达梦 DM8 | GORM | 社区 gorm driver（dm-go） |
| Oracle | GORM | `gorm.io/driver/oracle`（GORM 官方驱动） |
| StarRocks | GORM | MySQL 线协议兼容（Doris 系） |
| DuckDB | GORM | 社区 gorm driver；嵌入式分析型 OLAP（"分析界的 SQLite"） |
| TimescaleDB | GORM | PostgreSQL 扩展，向量侧叠加 pgvector |
| ScyllaDB | Cassandra | 同一 CQL 二进制协议直连（见 cassandra/README 兼容性注记） |
| AWS DocumentDB / Azure Cosmos DB (Mongo API) | MongoDB | Mongo 线协议兼容 |
| Zilliz Cloud | Milvus | 官方 SDK 兼容 |

> 不在此列的云托管服务（Pinecone 等闭源 SaaS）与多模型新贵不在适配计划内；
> Redis 在本库中定位为 [cache](./cache) 层而非主存储引擎。

---

## 系统架构

```mermaid
graph TB
    subgraph API["API 契约层"]
        Proto["Protobuf 定义<br/>PagingRequest · PaginationRequest<br/>FilterExpr · Sorting · FieldMask"]
    end

    subgraph Infra["基础设施层"]
        Pagination["Pagination<br/>分页策略 · 过滤引擎 · 排序转换"]
        Cache["Cache<br/>Redis Cache-Aside · SingleFlight 防击穿"]
        Audit["Audit<br/>审计日志 · Context 注入 · 变更追踪"]
        Viewer["Viewer<br/>身份上下文 · 权限检查 · 五级数据范围"]
        Vector["Vector<br/>向量检索契约 · 距离度量统一"]
    end

    subgraph DAL["数据访问层"]
        GORM["GORM"]
        ENT["Ent"]
        Mongo["MongoDB"]
        CH["ClickHouse"]
        Doris["Apache Doris"]
        ES["Elasticsearch"]
        OS["OpenSearch"]
        Meili["Meilisearch"]
        TS["Typesense"]
        Chroma["Chroma"]
        Qdrant["Qdrant"]
        Milvus["Milvus"]
        Weaviate["Weaviate"]
        Neo4j["Neo4j"]
        Nebula["NebulaGraph"]
        Influx["InfluxDB"]
        Cassandra["Cassandra"]
    end

    API --> Pagination
    Pagination --> DAL
    Cache --> DAL
    Audit --> DAL
    Viewer --> DAL
    Vector --> DAL
```

---

## 项目结构

```
go-crud/
├── api/                          # Protocol Buffers 契约定义与生成代码
│   ├── protos/pagination/v1/     # .proto 源文件 (PagingRequest / FilterExpr / Sorting)
│   └── gen/go/pagination/v1/     # buf 生成的 Go 代码
├── pagination/                   # 分页 · 过滤 · 排序核心工具包
│   ├── paginator/                # 分页器实现 (Page / Offset / Token)
│   ├── filter/                   # 过滤器转换器 (JSON 语法 / Google AIP 语法)
│   └── sorting/                  # 排序格式转换器
├── cache/                        # Redis 缓存层 (Cache-Aside + SingleFlight 防击穿)
├── audit/                        # 统一审计日志接口 (Auditor · Entry · Context)
├── viewer/                       # 查看者上下文 (身份 · 权限 · 五级数据范围)
├── vector/                       # 向量检索契约 (Query/Result · 距离度量 · pgvector 文本编解码)
├── gorm/                         # GORM 数据访问层 (CRUD · Upsert · 缓存 · 软删除)
├── entgo/                        # Ent 数据访问层 (CRUD · 树形查询 · 缓存 · 事务)
├── mongodb/                      # MongoDB 数据访问层 (CRUD · QueryBuilder)
├── clickhouse/                   # ClickHouse 数据访问层 (CRUD · 批量写入 · Upsert)
├── doris/                        # Apache Doris 数据访问层 (CRUD · Stream Load · SQL 查询)
├── elasticsearch/                # Elasticsearch 客户端与工具
├── opensearch/                   # OpenSearch 客户端与工具
├── meilisearch/                  # Meilisearch 数据访问层 (全文检索 · 泛型仓库 · 租户隔离)
├── typesense/                    # Typesense 数据访问层 (全文检索 · 泛型仓库 · 租户隔离)
├── chroma/                       # Chroma 数据访问层 (向量检索 · 泛型仓库 · 租户隔离)
├── qdrant/                       # Qdrant 数据访问层 (向量检索 · 租户隔离)
├── milvus/                       # Milvus 数据访问层 (向量检索 · 租户隔离)
├── weaviate/                     # Weaviate 数据访问层 (向量检索 · 租户隔离)
├── neo4j/                        # Neo4j 数据访问层 (节点 CRUD · 属性级租户)
├── nebula/                       # NebulaGraph 数据访问层 (节点 CRUD · nGQL 转义 · 属性级租户)
├── influxdb/                     # InfluxDB 数据访问层 (Flux 查询)
├── cassandra/                    # Cassandra 数据访问层 (裸 CQL 执行器 · 泛型仓库 · 租户隔离)
```

---

## 核心功能

### 数据访问层

每个数据访问层模块均提供统一的泛型 Repository 封装，基于 `mapper.CopierMapper[DTO, ENTITY]` 实现 DTO ↔ Entity 双向自动映射：

| 能力 | GORM | Ent | MongoDB | ClickHouse | Doris | ES / OS | InfluxDB |
|------|:----:|:---:|:-------:|:----------:|:-----:|:-------:|:--------:|
| Create / Get / Update / Delete | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 分页查询 (Page / Offset / Token) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 结构化过滤 (28 操作符) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 多字段排序 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 字段选择 (FieldMask) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 批量写入 (BatchCreate) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Upsert (INSERT ON CONFLICT) | ✅ | — | — | ✅ | ✅ | — | — |
| 软删除 (SoftDelete) | ✅ | — | — | — | — | — | — |
| 计数 (Count / CountWithOptions) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 存在性检查 (Exists) | ✅ | ✅ | ✅ | — | — | — | ✅ |
| Redis 缓存 | ✅ | ✅ | — | — | — | — | — |
| 树形查询 | — | ✅ | — | — | — | — | — |
| 事务支持 | ✅ | ✅ | — | — | ✅ | — | — |
| Stream Load | — | — | — | — | ✅ | — | — |
| SQL 原生查询 | — | — | — | — | ✅ | ✅ | — |
| 向量检索 (kNN / TopK) | ✅ pgvector | — | ✅ Atlas | ✅ | ✅ | ✅ kNN | — |

> 上表覆盖 7 个全量 DAL 模块。向量数据库（Qdrant / Milvus / Weaviate）、图数据库（Neo4j）与宽列数据库（Cassandra）提供聚焦的方法集：Create / BatchCreate / Get / GetByUUID / Count / Exists / DeleteByIDs / DeleteByUUIDs，另有 Query、条件删除（DeleteByFilter / DeleteByExpr / DeleteByWhere）、Upsert（Milvus 显式提供；Qdrant / Cassandra 的 Create 天然 Upsert）与 SearchByVector 按引擎提供。泛型 Update 与统一分页契约暂不在这五个模块范围内，能力细节见各模块 README。

### 向量检索（RAG / 语义检索）

通过独立的 [vector](./vector) 契约模块提供跨引擎统一的向量检索：`vector.Query` 表达请求（向量字段、查询向量、TopK、距离度量、元数据过滤），`vector.Result[T]` 返回「相似度分恒为越大越相似」的命中列表。

| 引擎 | 底层语法 | 度量时机 | 元数据过滤 | 备注 |
|------|----------|----------|------------|------|
| GORM (PostgreSQL) | pgvector `<->` / `<=>` / `<#>` | 查询期 | whereSelectors 通道 | 实体字段用 `vector.Float32Vector`（`gorm:"type:vector(N)"`），附 HNSW 索引创建 |
| MongoDB | Atlas `$vectorSearch` 聚合 | mapping（Search 索引） | pre-filter + Builder | 需要 Atlas 7.0+ / 自管 8.0+，附 Search 索引创建/删除 |
| Elasticsearch 8+/9.x | 顶层 `knn` 子句 + dense_vector | mapping（similarity） | knn.filter（query DSL） | 支持与 query 同体的混合检索 |
| OpenSearch 2.11+ | `query.knn` + knn_vector | mapping（space_type） | knn.filter（DSL） | 建索引自动开启 `index.knn` |
| ClickHouse | cosineDistance / L2Distance / dotProduct | 查询期 | baseWhere + whereArgs | 距离函数暴力检索，分数在 Go 侧重算 |
| Doris 3.0+ | cosine_distance / l2_distance / inner_product | 查询期 | baseWhere + whereArgs | 启用向量索引后自动加速 |
| Qdrant | Query API（最近邻） | 集合创建时固定 | qdrant.Filter（payload 过滤，配合载荷索引） | tenant_id 整数载荷索引；Filter 注入租户条件；按 ID 直取路径客户端租户校验 |
| Milvus 2.4+ | Search（AUTOINDEX ANN） | 索引创建时固定 | Milvus 表达式 pre-filter | tenant_id 列标记 partition key；表达式注入租户谓词；按主键直取路径客户端租户校验 |
| Weaviate 1.27+ | GraphQL nearVector | 建库期固定（vectorIndexConfig.distance） | Where 条件 pre-filter | 属性名强制小写开头（GraphQL 命名约定）；Where 注入租户条件；按 UUID 直取路径客户端租户校验 |

```go
// 各引擎同构的检索请求
q := &vector.Query{
    Field:  "embedding",
    Vector: embedding,        // []float32
    TopK:   10,
    Metric: vector.MetricCosine,
}

// ES / OpenSearch（客户端方法）
res, err := client.KnnSearch(ctx, "docs", q)
// GORM / MongoDB / ClickHouse / Doris（Repository 方法，过滤经 where/builder 通道）
res, err := repo.SearchByVector(ctx, baseWhereOrBuilder, q)
// Qdrant / Milvus / Weaviate（Repository 方法，过滤经 q.Filter 引擎原生条件通道）
res, err := repo.SearchByVector(ctx, q)
```

统一约定：
- **分数语义**：`Score` 恒为「越大越相似」，各引擎把原生距离/分数换算到该语义（换算规则见各模块实现注释）；
- **TopK 语义**：向量检索是 TopK 近邻而非分页，`Total` 即命中条数；
- **租户隔离**：Repository 侧检索沿用各模块租户行级强制（tenant 谓词注入）的既有约定；
- InfluxDB / Ent / Cassandra / Neo4j 暂不提供向量检索。

### 过滤操作符

基于 Protobuf 定义的结构化过滤引擎，支持 28 种操作符：

| 分类 | 操作符 |
|------|--------|
| 基本比较 | `EQ` `NEQ` `GT` `GTE` `LT` `LTE` |
| 模糊匹配 | `LIKE` `ILIKE` `NOT_LIKE` |
| 集合操作 | `IN` `NIN` |
| 空值判断 | `IS_NULL` `IS_NOT_NULL` |
| 范围与正则 | `BETWEEN` `REGEXP` `IREGEXP` |
| 字符串操作 | `CONTAINS` `STARTS_WITH` `ENDS_WITH` `ICONTAINS` `ISTARTS_WITH` `IENDS_WITH` |
| JSON / 数组 | `JSON_CONTAINS` `ARRAY_CONTAINS` `EXISTS` |
| 全文检索 | `SEARCH` `EXACT` `IEXACT` |

支持 `AND` / `OR` 多层嵌套组合，通过 `FilterExpr` 表达任意复杂的查询逻辑。

### 分页策略

| 模式 | 适用场景 | 说明 |
|------|----------|------|
| **Page-Based** | 传统 Web 分页 | 页码 + 页大小，适合有总页数展示的列表 |
| **Offset-Based** | API 跳页查询 | 偏移量 + 限制数，适合灵活跳页 |
| **Token-Based** | 无限滚动 / 流式加载 | 基于游标的分页，性能稳定不偏移 |

### 缓存层

| 能力 | 说明 |
|------|------|
| Cache-Aside 模式 | 读时回填，写时失效，保证数据一致性 |
| SingleFlight 防击穿 | 并发请求自动合并，保护后端数据库 |
| 单条 / 列表独立 TTL | 单条缓存与列表缓存支持不同的过期策略 |
| 指标监控 | 内置缓存命中率、延迟等指标采集 |

### 审计日志

| 能力 | 说明 |
|------|------|
| Auditor 接口 | 统一的审计日志记录接口，支持同步写入与异步缓冲 |
| Context 注入 | 通过 Context 透传审计信息，无侵入式集成 |
| Entry 数据模型 | 标准化的审计记录结构，包含操作者、操作类型、变更内容 |
| Noop 实现 | 内置空实现，无审计需求时零开销 |

### 数据权限控制

| 范围级别 | 说明 |
|----------|------|
| **SELF** | 仅限本人创建 / 拥有的数据 |
| **UNIT** | 组织维度隔离，支持本部门及下级部门 |
| **USER** | 指定的用户列表 |
| **ALL** | 全量放行，不注入过滤条件 |
| **NONE** | 禁止任何数据访问 |

---

## 技术栈

| 层级 | 技术 | 说明 |
|------|------|------|
| 语言 | Go 1.24+ | 高性能编译型语言，泛型支持 |
| ORM | GORM / Ent | 主流关系型 ORM，按需选用 |
| 文档数据库 | MongoDB | NoSQL 文档存储 |
| OLAP 引擎 | ClickHouse / Apache Doris | 列式存储，极致分析性能 |
| 搜索引擎 | Elasticsearch / OpenSearch | 全文检索与数据分析 |
| 向量数据库 | Qdrant / Milvus / Weaviate | 向量检索与多租户向量隔离 |
| 图数据库 | Neo4j / NebulaGraph | 属性图存储与 Cypher / nGQL 查询 |
| 时序数据库 | InfluxDB | 时序数据采集与分析 |
| 宽列数据库 | Cassandra | 高可用宽列存储，ScyllaDB 直连兼容 |
| 缓存 | Redis | 内存数据库，防击穿保护 |
| DTO 映射 | go-utils/mapper | 泛型 CopierMapper，双向自动映射 |
| API 定义 | Protobuf + buf.build | 接口契约优先，跨语言支持 |
| 日志 | go-wind/log | go-wind 框架日志集成 |
| 可观测性 | OpenTelemetry | 分布式追踪与指标（GORM / Ent） |

---

## 快速开始

### 安装

```bash
# 按需安装所需模块

go get github.com/tx7do/go-crud/gorm         # GORM
go get github.com/tx7do/go-crud/entgo         # Ent
go get github.com/tx7do/go-crud/mongodb       # MongoDB
go get github.com/tx7do/go-crud/clickhouse    # ClickHouse
go get github.com/tx7do/go-crud/doris         # Apache Doris
go get github.com/tx7do/go-crud/elasticsearch # Elasticsearch
go get github.com/tx7do/go-crud/opensearch    # OpenSearch
go get github.com/tx7do/go-crud/qdrant        # Qdrant
go get github.com/tx7do/go-crud/milvus        # Milvus
go get github.com/tx7do/go-crud/weaviate      # Weaviate
go get github.com/tx7do/go-crud/neo4j         # Neo4j
go get github.com/tx7do/go-crud/nebula        # NebulaGraph
go get github.com/tx7do/go-crud/influxdb      # InfluxDB
go get github.com/tx7do/go-crud/cassandra     # Cassandra
```

### 示例：GORM Repository

```go
package main

import (
    "context"
    "fmt"

    "github.com/tx7do/go-crud/gorm"
    "github.com/tx7do/go-utils/mapper"
    paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

// 1. 定义 Entity（数据库表映射）
type UserEntity struct {
    ID    int64 `gorm:"primaryKey;autoIncrement"`
    Name  string `gorm:"column:name;type:varchar(100)"`
    Email string `gorm:"column:email;type:varchar(200)"`
}

func (UserEntity) TableName() string { return "users" }

// 2. 创建 Repository
func main() {
    ctx := context.Background()

    m := mapper.NewCopierMapper[User, UserEntity]()
    repo := gorm.NewRepository[User, UserEntity](m)

    // 创建记录
    user, _ := repo.Create(ctx, db, &User{Name: "John", Email: "john@example.com"}, nil)

    // 分页查询
    page := uint32(1)
    pageSize := uint32(10)
    result, _ := repo.ListWithPaging(ctx, db, &paginationV1.PagingRequest{
        Page:     &page,
        PageSize: &pageSize,
    })
    fmt.Printf("Total: %d, Items: %d\n", result.Total, len(result.Items))
}
```

### 示例：ClickHouse Repository

```go
package main

import (
    "github.com/tx7do/go-crud/clickhouse"
    "github.com/tx7do/go-utils/mapper"
)

func main() {
    // 创建 Client
    client, _ := clickhouse.NewClient(
        clickhouse.WithDsn("clickhouse://default:123456@localhost:9000/my_database"),
    )

    // 创建 Repository
    m := mapper.NewCopierMapper[Event, EventEntity]()
    repo := clickhouse.NewRepository[Event, EventEntity](client, m, "events", logger)

    // 批量写入
    events := []*Event{{...}, {...}}
    repo.BatchCreate(ctx, events, nil)

    // 分页查询
    result, _ := repo.ListWithPaging(ctx, req)
}
```

### 示例：结构化过滤

```go
// 使用 Protobuf FilterExpr 构建复杂查询
page := uint32(1)
pageSize := uint32(10)
result, _ := repo.ListWithPaging(ctx, db, &paginationV1.PagingRequest{
    Page:     &page,
    PageSize: &pageSize,
    FilteringType: &paginationV1.PagingRequest_FilterExpr{
        FilterExpr: &paginationV1.FilterExpr{
            Type: paginationV1.ExprType_AND,
            Conditions: []*paginationV1.FilterCondition{
                {Field: "status", Op: paginationV1.Operator_EQ, Value: &paginationV1.FilterCondition_Value{Value: "active"}},
                {Field: "age", Op: paginationV1.Operator_GTE, Value: &paginationV1.FilterCondition_Value{Value: "18"}},
            },
        },
    },
})
```

---

## 与同类项目的区别

| 特性 | go-crud | 纯手写 Repository | 其他 CRUD 库 |
|------|---------|-------------------|-------------|
| 多引擎统一 API | ✅ 17 种引擎 | ❌ 每种手写 | ❌ 通常只支持一种 |
| 泛型类型安全 | ✅ DTO ↔ Entity 双向映射 | ⚠️ 视实现而定 | ⚠️ 部分支持 |
| Protocol Buffers 契约 | ✅ 标准化接口定义 | ❌ | ❌ |
| 结构化过滤引擎 | ✅ 28 操作符 + AND/OR 嵌套 | ❌ | ⚠️ 基础过滤 |
| 三种分页策略 | ✅ Page / Offset / Token | ❌ | ❌ |
| 内置缓存 | ✅ Cache-Aside + 防击穿 | ❌ | ❌ |
| 审计日志 | ✅ 全链路追踪 | ❌ | ❌ |
| 数据权限控制 | ✅ 五级数据范围 | ❌ | ❌ |
| Upsert 支持 | ✅ INSERT ON CONFLICT | ⚠️ 手写 | ❌ |
| OLAP 引擎支持 | ✅ ClickHouse + Doris | ❌ | ❌ |
| 搜索引擎支持 | ✅ Elasticsearch + OpenSearch | ❌ | ❌ |
| 时序数据库支持 | ✅ InfluxDB | ❌ | ❌ |
| 向量数据库支持 | ✅ Qdrant + Milvus + Weaviate（另有 pgvector / Atlas / ES kNN） | ❌ | ❌ |
| 图数据库支持 | ✅ Neo4j / NebulaGraph | ❌ | ❌ |
| 宽列数据库支持 | ✅ Cassandra（ScyllaDB 直连兼容） | ❌ | ❌ |

---

## 贡献

欢迎提交 Issue 或 Pull Request 参与项目改进。贡献前请确保：

- 代码通过 `go vet` 检查
- 新功能有对应的单元测试
- 遵循项目现有的代码规范

## 许可证

本项目基于 [MIT 许可证](./LICENSE) 开源，允许自由使用、修改和分发。
