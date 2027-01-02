# Chroma Package

[![codecov](https://codecov.io/gh/tx7do/go-crud/graph/badge.svg?token=UJ6GE6WMNE)](https://codecov.io/gh/tx7do/go-crud)

基于官方 Go 客户端 [chroma-go](https://github.com/amikos-tech/chroma-go) 的
[Chroma](https://www.trychroma.com) 向量数据库访问层封装，与 qdrant / milvus /
weaviate 等模块同级的泛型 DAL 封装。

Chroma 是 AI 原生开源向量数据库：每条记录 = 字符串 ID + 文档文本 + 扁平标量
元数据 + 向量，检索面为相似度召回 + 元数据/文档过滤。本模块提供集合管理、
实体 ↔ 记录转换、结构化元数据过滤、统一向量检索契约与租户行级强制。

## 特性

- **统一向量检索契约**：`SearchByVector(ctx, *vector.Query)` 接入跨引擎的
  `github.com/tx7do/go-crud/vector` 契约，分数统一为「相似度分，越大越相似」
  （cosine: 1-d；l2: 1/(1+d)；ip: -d，度量由集合 HNSW 空间决定）；
- **实体 ↔ 记录转换**：json 标签映射元数据（标量字段），`chroma:"document"`
  标签映射文档文本，`chroma:"embedding"` 标签映射向量（record.go 约定）；
- **结构化元数据过滤**：FilterExpr → chroma where（`$eq/$ne/$gt/$gte/$lt/
  $lte/$in` + `$and/$or` 组合）+ WhereDocument 文本子串过滤（CONTAINS/SEARCH）；
- **多租户强制**（fail-closed）：实体嵌入 `chroma/mixin.TenantID` 即启用，
  写入强制覆盖 tenant_id，读路径服务端注入 `tenant_id` 匹配 + 命中后客户端
  校验（异租户记录折叠为未找到，无存在性泄露）；Chroma 原生 tenant/database
  为基础设施层隔离（`WithTenant` / `WithDatabase`）；
- **可伪造测试**：SDK 的 Client / Collection 均为接口，`WithChromaClient`
  注入伪造实现即可全离线覆盖 Repository 路径。

## Docker 部署

```bash
docker pull chromadb/chroma
docker run -itd --name chroma \
    -p 8000:8000 \
    -e ANONYMIZED_TELEMETRY=False \
    chromadb/chroma
```

- HTTP API：`http://localhost:8000`（v2 路径前缀 `/api/v2`）

## 快速开始

### 1. 安装依赖

```bash
go get github.com/tx7do/go-crud/chroma
```

### 2. 定义 Entity（含租户 mixin）

```go
import (
	"github.com/tx7do/go-crud/chroma/mixin"
)

// Entity 转换约定：
//   - json "id" 字段：字符串主键（Chroma 要求）
//   - `chroma:"document"` 标签：文档文本
//   - `chroma:"embedding"` 标签：向量（[]float32）
//   - 其余标量导出字段（string/bool/int*/float*）：元数据
//   - slice/map 等复杂字段被跳过（Chroma 元数据仅支持扁平标量）
type DocEntity struct {
	ID       string    `json:"id"`
	Title    string    `json:"title"`
	Status   string    `json:"status,omitempty"`
	Document string    `json:"document" chroma:"document"`
	Emb      []float32 `json:"-" chroma:"embedding"`
	mixin.TenantID
}

type DocDTO struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Document string `json:"document"`
}
```

### 3. 创建 Client、集合与 Repository

```go
client, err := chroma.NewClient(
	chroma.WithHost("http://127.0.0.1:8000"),
	chroma.WithAPIKey("sk-..."),      // 可选：鉴权代理场景
	chroma.WithTenant("default_tenant"),
	chroma.WithDatabase("default_database"),
)
if err != nil {
	panic(err)
}
defer client.Close()

// 建集合（幂等；维度与度量写入集合元数据保留键 + HNSW 空间）
_ = client.EnsureCollection(ctx, "docs", 3, vector.MetricCosine, nil)

repo := chroma.NewRepository[DocDTO, DocEntity](
	client, "docs", vector.MetricCosine,
	mapper.NewCopierMapper[DocDTO, DocEntity](),
	nil,
)
```

### 4. 写入 / 读取 / 删除

```go
// 创建（upsert 语义）
created, err := repo.Create(ctx, &DocEntity{
	ID: "doc-1", Title: "太空电梯", Document: "一部硬核科幻...",
	Emb: []float32{0.1, 0.2, 0.3},
})

// 批量创建
_, _ = repo.BatchCreate(ctx, []*DocEntity{created})

// 按主键直读
dto, err := repo.GetByID(ctx, "doc-1")

// 按元数据过滤列表（offset/limit 分页；无过滤时 Total 为集合精确总数）
items, total, err := repo.List(ctx, &paginationV1.FilterExpr{
	Type: paginationV1.ExprType_AND,
	Conditions: []*paginationV1.FilterCondition{{
		Field:      "status",
		Op:         paginationV1.Operator_EQ,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
	}},
}, 10, 0)

// 按过滤部分更新（命中主键后按 ID 提交，非原子，见「局限与边界」）
_, err = repo.UpdateByFilter(ctx, filterExpr, map[string]any{"status": "closed"})

// 统计（精确）
total, err := repo.Count(ctx)

// 删除（按过滤 / 按主键；空过滤器 fail-closed）
deleted, err := repo.DeleteByFilter(ctx, filterExpr)
err = repo.DeleteByID(ctx, "doc-1")
```

### 5. 向量检索（统一契约）

```go
res, err := repo.SearchByVector(ctx, &vector.Query{
	Vector: []float32{0.1, 0.2, 0.3},
	TopK:   10,
	MinScore: 0.5, // 相似度下限（换算后过滤）
	Filter: chroma.EqString("status", "open"), // 可选：元数据过滤
	// Filter: chroma.Contains("关键词"),     // 可选：文档文本过滤
})
// res.Hits[i].Score  相似度分（越大越相似）
// res.Hits[i].Value  DTO
// res.Total          命中数
// res.Raw            SDK 原始结果（distances 等）
```

## 租户隔离

| 路径 | 机制 |
|------|------|
| Create / BatchCreate | 实体嵌入 `mixin.TenantID` 后，`viewer.EnforceOnScopedInstance` 强制覆盖 tenant_id |
| List / SearchByVector | `InjectTenantWhere` 服务端注入 `tenant_id == <tid>` 元数据过滤 |
| GetByID / List / Search（命中后） | 客户端校验命中租户；不一致折叠为 `ErrDocumentNotFound`（无存在性泄露） |
| Delete / UpdateByFilter | 过滤器注入租户谓词后才提交 |

缺 ViewerContext → 中止（fail-closed，`viewer.ErrMissingViewer`）；
平台/系统视图 → 放行；租户业务视图 → 强制。

## API 参考

### Client

| 方法 | 说明 |
|------|------|
| `NewClient(opts...)` | 创建客户端（lazy 连接；`WithChromaClient` 注入伪造实现） |
| `CheckConnect()` | 健康探测（Heartbeat，3s 短超时） |
| `Version(ctx)` | 服务端版本 |
| `HasCollection / EnsureCollection / CreateCollection / DeleteCollection` | 集合生命周期（删除幂等） |
| `CountDocuments(ctx, name)` | 集合文档总数（精确） |
| `UpsertDocuments / AddDocuments / UpdateDocuments` | 记录写入（upsert / add / 按 ID 部分更新） |
| `GetDocuments(ctx, name, where, whereDoc, ids, limit, offset)` | 过滤/ID 取回（返回原始行） |
| `DeleteByFilter / DeleteByIDs` | 按过滤删除（返回条数）/ 按主键删除 |
| `QueryByVectors(ctx, name, vectors, topK, where, whereDoc)` | 向量检索 |

### Repository

| 方法 | 说明 |
|------|------|
| `Create(ctx, dto) / BatchCreate(ctx, dtos)` | upsert 写入 |
| `GetByID(ctx, id)` | 按主键直读 |
| `List(ctx, filterExpr, limit, offset)` | 过滤列表（无过滤时精确 Total） |
| `UpdateByFilter(ctx, filterExpr, patch)` | 过滤命中 → 按 ID 部分更新（非原子） |
| `DeleteByFilter(ctx, filterExpr) / DeleteByID(ctx, id)` | 删除 |
| `Count(ctx)` | 集合总数 |
| `SearchByVector(ctx, *vector.Query)` | 统一向量检索契约 |

### 算子映射（where.go）

| FilterExpr 算子 | chroma where | 备注 |
|-----------------|--------------|------|
| EQ / EXACT / IEXACT | `$eq` | 标量类型感知（string/int64/float64/bool） |
| NEQ | `$ne` | |
| GT / GTE / LT / LTE | `$gt / $gte / $lt / $lte` | 数值 |
| IN | `$in` | 空 IN 不可表达 → `ErrInvalidFilter`（fail-closed） |
| BETWEEN | `$gte && $lte`（And 组合） | |
| CONTAINS / ICONTAINS / SEARCH | WhereDocument `$contains` | 独立参数，服务端与 where 按 AND 组合 |
| NIN / IS_NULL / IS_NOT_NULL / EXISTS / LIKE / REGEXP / 前后缀 | 不支持 | chroma-go 未暴露对应构建器，明确报错 |

## 局限与边界

- **元数据仅扁平标量**：string/int64/float64/bool；slice/map/嵌套结构在编码
  时被跳过（不报错）——文档模型即扁平标量，数组语义请拆分为多条记录。
- **跨类型 OR 不可表达**：元数据条件与文档条件（CONTAINS 系）不能互为 OR
  （chroma 协议限制），命中即返回 `ErrInvalidFilter`（fail-closed）。
- **无按过滤更新端点**：`UpdateByFilter` 实现为「过滤命中主键（上限 100 条）
  → 按 ID 批量部分更新」，并发写入下存在中间态。
- **无总数语义**：带过滤的列表 Total 为返回行数（chroma 协议无 filtered
  count）；无过滤时 Total 为集合 Count（精确）。
- **删除计数**：`DeleteByFilter` 经「删除前后 Count 差值」推算，并发删除时
  不精确；按主键删除无计数。
- **向量检索为单查询向量**：vector.Query 的语义（单向量）；多查询向量请
  直接使用 `Client.QueryByVectors`。
- **租户为行级模拟**：Chroma 原生 tenant/database 是基础设施层隔离
  （多库部署），行级隔离靠 tenant_id 元数据（与 qdrant/milvus 模块同构）。
- **依赖版本注意**：chroma-go v0.4.1 依赖 chroma-go-local v0.3.4——该版本
  在 sum.golang.org 的校验和与现源不符（tag 被上游重打）。本模块已在
  go.mod 中固定 `chroma-go-local v0.3.5`（校验干净版本）绕开，勿降级。

## 测试

```bash
# 离线单测（fake client + 纯单测，无需服务端）
go test ./...

# 集成测试（需本地 Chroma）
docker run -d --name chroma-it -p 8000:8000 -e ANONYMIZED_TELEMETRY=False chromadb/chroma
KRATOS_IT=1 CHROMA_HTTP_ADDR=http://127.0.0.1:8000 go test ./... -run Integration
```

集成覆盖：集合生命周期（幂等建删）、文档 CRUD + 过滤列表 + 按过滤更新 +
向量检索、租户读写全链路。

## 依赖

| 模块 | 用途 |
|------|------|
| `github.com/amikos-tech/chroma-go` | 官方 Go 客户端（v2 API，接口化） |
| `github.com/tx7do/go-crud/api` | pagination v1 protobuf 契约 |
| `github.com/tx7do/go-crud/vector` | 统一向量检索契约（Query/Hit/分数换算） |
| `github.com/tx7do/go-crud/viewer` | 身份上下文与租户强制 |
| `github.com/tx7do/go-utils/mapper` | DTO ↔ Entity 复制映射 |
| `github.com/tx7do/go-wind` | log / errors 基建 |
