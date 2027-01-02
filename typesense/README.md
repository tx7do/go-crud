# Typesense Package

[![codecov](https://codecov.io/gh/tx7do/go-crud/graph/badge.svg?token=UJ6GE6WMNE)](https://codecov.io/gh/tx7do/go-crud)

基于官方 `github.com/typesense/typesense-go/v4` 的 Typesense 数据访问层封装，
与 entgo / gorm / mongodb / meilisearch 等模块同级的泛型 DAL 封装。

Typesense 是开源、容错优先的全文搜索引擎：schema-first 集合模型、词级模糊
匹配（typo 容错）、`:=` 精确过滤、facet 分布与高亮。本模块提供统一契约的
CRUD / 分页列表 / 全文检索扩展 API / 集合 schema 管理与租户行级强制。
Typesense 写入是**同步操作**（无异步任务），与 meilisearch 模块的任务等待
机制不同。

## 特性

- **统一数据访问契约**：`Repository[DTO, ENTITY]` + `mapper.CopierMapper`，
  与 mongodb / meilisearch 等模块同构的方法面；
- **精确总数列表**：列表/计数走 `/documents/search` 端点（q 为空即纯过滤
  浏览），响应 `Found` 为精确总数；
- **全文检索扩展 API**：`SearchWithPaging(ctx, q, req, opts...)` 支持关键词
  相关性检索 + query_by 字段权重 + 高亮 + Facet 分布 + 容错/前缀/丢词阈值
  + 置顶/隐藏文档 + 服务端查询缓存；
- **原生按过滤更新/删除**：`Update(ctx, qb, patch)` / `Delete(ctx, qb)` 走
  服务端原子操作（PATCH/DELETE /documents?filter_by=...），无命中上限、
  无中间态（优于 meilisearch 模块的模拟实现）；
- **三种分页**：Offset（原生 offset/limit）/ Page（原生 page/per_page）/
  Token（共享 HMAC 签名游标，`id:>last_id` keyset 续页）；
- **结构化过滤**：28 算子中的 Typesense 原生交集 + 值与属性名全量转义
  （反引号字面量 + 保留字包裹，杜绝 filter_by 注入）；
- **多租户强制**（fail-closed）：实体嵌入 `typesense/mixin.TenantID` 即启用，
  写入强制覆盖 tenant_id，读路径服务端注入 `tenant_id:=` 过滤 + 命中后
  客户端校验（异租户文档折叠为未找到，无存在性泄露）；
- **schema-first 管理**：`CollectionSchema` / `Field` 构建器（类型/可排序/
  facet/可选/中缀/语言），`EnsureCollection` 幂等建集合 + schema 扩展；
- **可伪造测试**：SDK 高层封装全部经由生成的 `APIClientInterface` 发请求，
  `WithAPIClient` 注入伪造实现即可全离线覆盖 Repository 路径。

## Docker 部署

```bash
docker pull typesense/typesense:30.2
docker run -itd --name typesense \
    -p 8108:8108 \
    -e TYPESENSE_API_KEY=devkey \
    -e TYPESENSE_DATA_DIR=/data \
    typesense/typesense:30.2
```

- HTTP API：`http://localhost:8108`
- `TYPESENSE_DATA_DIR` 为容器内路径，生产环境建议挂载卷持久化

## 快速开始

### 1. 安装依赖

```bash
go get github.com/tx7do/go-crud/typesense
```

### 2. 定义 Entity（含租户 mixin）与 DTO

```go
import (
	"github.com/tx7do/go-crud/typesense/mixin"
)

// Entity：json 标签即文档字段名；id 为 Typesense 保留主键字段（字符串）。
// 嵌入 mixin.TenantID 即启用租户隔离（文档字段 tenant_id）。
type ArticleEntity struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
	mixin.TenantID
}

type ArticleDTO struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
}
```

### 3. 创建 Client、集合与 Repository

```go
client, err := typesense.NewClient(
	typesense.WithHost("http://127.0.0.1:8108"),
	typesense.WithAPIKey("devkey"),
)
if err != nil {
	panic(err)
}
defer client.Close()

// schema-first：建集合（幂等；过滤/排序/facet 字段必须在此声明）
_ = client.EnsureCollection(ctx, &typesense.CollectionSchema{
	Name: "articles",
	Fields: []*typesense.Field{
		typesense.NewField("id", typesense.FieldTypeInt64).Sortable(),
		typesense.NewField("title", typesense.FieldTypeString),
		typesense.NewField("status", typesense.FieldTypeString).Optional().Facet(),
		typesense.TenantIDField(),
	},
	DefaultSortingField: "id",
})

repo := typesense.NewRepository[ArticleDTO, ArticleEntity](
	client, "articles",
	mapper.NewCopierMapper[ArticleDTO, ArticleEntity](),
	nil,
).WithQueryBy("title") // 默认可检索字段（全文检索 q 非空时必填）
```

### 4. 写入 / 读取 / 删除（同步语义）

```go
// 创建（upsert：同主键整体替换；严格冲突语义用 client.CreateDocument）
created, err := repo.Create(ctx, &ArticleDTO{ID: 1, Title: "太空电梯", Status: "open"})

// 批量创建（JSONL 导入，分批 upsert；任一条目失败返回 ErrBatchInsertDocument）
_, _ = repo.BatchCreate(ctx, []*ArticleDTO{created})

// 按过滤取单条
qb := query.NewQueryBuilder()
qb.SetEqual("status", "open")
dto, err := repo.Get(ctx, qb, nil)

// 按主键直读
dto, err = repo.GetByID(ctx, "1", nil)

// 分页列表（Found 精确）
items, total, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{
	Page:     ptr(uint32(1)),
	PageSize: ptr(uint32(10)),
})

// 按过滤部分更新（服务端原子执行，无命中上限）
_, err = repo.Update(ctx, qb, map[string]any{"status": "closed"})

// 按主键部分更新
_, err = repo.UpdateByID(ctx, "1", map[string]any{"status": "closed"})

// 统计 / 存在性（Found 精确）
total, err := repo.Count(ctx, qb)
ok, err := repo.Exists(ctx, qb)

// 删除（按过滤 / 按主键；空过滤器 fail-closed）
deleted, err := repo.Delete(ctx, qb)
err = repo.DeleteByID(ctx, "1")
```

### 5. 全文检索（q + 高亮 + Facet）

```go
result, err := repo.SearchWithPaging(ctx, "太空电梯", &paginationV1.PagingRequest{
	Page:     ptr(uint32(1)),
	PageSize: ptr(uint32(10)),
},
	typesense.WithQueryBy("title", "status"), // q 非空时必填
	typesense.WithHighlight("<em>", "</em>", "title"),
	typesense.WithFacets("status"),
	typesense.WithNumTypos(1),          // 容错错字数（0 关闭）
	typesense.WithPrefix(true),         // 末词前缀匹配
	typesense.WithDropTokensThreshold(1), // 丢词阈值（0 关闭，全词匹配）
	typesense.WithUseCache(60),         // 服务端查询缓存
)
// result.Items             []*DTO
// result.Total             Found 精确总数
// result.FacetDistribution facet 名 → 值 → 计数
// result.RawHits           原始命中（含 Highlight 高亮块）
// result.Response          SDK 原始响应
```

## 租户隔离

| 路径 | 机制 |
|------|------|
| Create / BatchCreate | 实体嵌入 `mixin.TenantID` 后，`viewer.EnforceOnScopedInstance` 强制覆盖 tenant_id |
| List / Get / Count / Exists / Search | `InjectTenantFilterIntoBuilder` 服务端注入 `tenant_id:=` 过滤 |
| GetByID / Get（命中后） | 客户端校验命中租户；不一致折叠为 `ErrDocumentNotFound`（无存在性泄露） |
| Delete / Update | 过滤器注入租户谓词后才提交 |

缺 ViewerContext → 中止（fail-closed，`viewer.ErrMissingViewer`）；
平台/系统视图 → 放行；租户业务视图 → 强制。

## API 参考

### Client

| 方法 | 说明 |
|------|------|
| `NewClient(opts...)` | 创建客户端（lazy 连接；`WithAPIClient` 注入伪造实现） |
| `CheckConnect()` | 健康探测（/health，3s 短超时） |
| `HasCollection / EnsureCollection / CreateCollection / DeleteCollection` | 集合生命周期（同步） |
| `UpdateCollectionSchema` | schema 扩展（扩字段/改声明） |
| `CollectionDocumentsCount` | 集合文档总数（集合元信息） |
| `UpsertDocument / CreateDocument` | 文档写入（同步；Create 同主键冲突 → `ErrDocumentConflict`） |
| `BatchUpsertDocuments` | JSONL 批量导入（分批 upsert，逐条失败计数） |
| `GetDocument / UpdateDocument` | 单文档直读 / 部分更新 |
| `UpdateByFilter / DeleteByFilter` | 原生按过滤批量更新 / 删除（返回条数） |
| `Search(ctx, name, params)` | 检索（列表与全文共用端点） |

### Repository

| 方法 | 说明 |
|------|------|
| `ListWithPaging(ctx, *PagingRequest)` | 过滤列表（Page/Offset/Token 三种分页，Found 精确） |
| `ListWithPagination(ctx, *PaginationRequest)` | 同上（结构化 oneof 分页） |
| `Get(ctx, qb, viewMask)` | 按过滤取单条（无命中 → `ErrDocumentNotFound`） |
| `GetByID(ctx, id, viewMask)` | 按主键直读（无投影参数） |
| `Create / BatchCreate` | upsert 写入（同步语义） |
| `Update(ctx, qb, patch)` | 原生按过滤部分更新（服务端原子，0 命中 → `ErrDocumentNotFound`） |
| `UpdateByID(ctx, id, patch)` | 按主键部分更新 |
| `Delete(ctx, qb) (int64, error)` | 原生按过滤删除（空过滤器 fail-closed） |
| `DeleteByID(ctx, id)` | 按主键删除 |
| `Count(ctx, qb) / Exists(ctx, qb)` | 精确计数 / 存在性 |
| `SearchWithPaging(ctx, q, req, opts...)` | 全文检索（query_by / 高亮 / Facet / 容错阈值） |

### 算子映射（filter 子包）

| FilterExpr 算子 | filter_by 表达式 | 备注 |
|-----------------|------------------|------|
| EQ / EXACT / IEXACT | `field := v` | 精确匹配；Typesense 值比较本身大小写敏感 |
| LIKE / ILIKE / CONTAINS / ICONTAINS | `field: v` | 词级模糊匹配（最近的模糊语义） |
| STARTS_WITH / ISTARTS_WITH | `field := v*` | 精确前缀匹配（值内 `*` 被剥离） |
| NEQ | `field :!= v` | |
| IN / NIN | `field := [v1, v2]` / `field :!= [v1, v2]` | 空 IN/NIN 不可表达 → `ErrInvalidFilter`（fail-closed） |
| GT / GTE / LT / LTE | `field :> v` 等 | 数值 / 字典序 |
| BETWEEN | `field:[a..b]` | 原生闭区间 |
| IS_NULL / IS_NOT_NULL / EXISTS | 不支持 | Typesense 无存在性/NULL 过滤语义 |
| ENDS_WITH / REGEXP / SEARCH / JSON_CONTAINS / ARRAY_CONTAINS | 不支持 | 明确报错；全文关键词走 q 参数 |

## 局限与边界

- **id 是保留字符串主键（服务端强制）**：文档 `id` 必须是字符串——数字值
  直接被服务端以 "Document's `id` field should be a string" 拒绝（经实测
  确认）。全库 int64 ID 约定下请以 `strconv.FormatInt(id, 10)` 写入；集合
  schema 中声明名为 `id` 的字段无效（类型被忽略），`default_sorting_field`
  也不能指向 `id`。
- **query_by 是所有检索路径的前置条件（服务端强制）**：search 端点对空 q
  的纯过滤浏览同样要求 query_by（实测确认），且 `id` 不可作为 query_by
  字段。Repository 在未显式设置时自动注入 `WithQueryBy` 配置，两者皆无则
  fail-closed（`ErrInvalidRequest`）。
- **Token 游标的字典序语义**：`id:>` 按字符串字典序比较，数值主键请以定长
  零填充形式写入 id，否则深翻页可能漏行/重复；不满足前提时请改用
  offset/page 分页。深度分页另受服务端 `pagination_threshold` 约束（默认
  50000 行）。
- **schema-first**：过滤/排序/facet/检索能力都是 schema 声明先行——字段未
  声明 `index`（过滤/检索）或 `sort`（排序）时服务端以 400 拒绝（映射为
  `ErrInvalidFilter`）。
- **per_page 上限**：服务端单页最大 250 行（共享分页器 MaxLimit=100 在其内）。
- **无存在性/NULL 过滤**：IS_NULL / IS_NOT_NULL / EXISTS 明确报错不做降级。
- **大小写敏感**：`:=` 精确过滤区分大小写（Meilisearch 则不敏感），跨引擎
  迁移时注意语义差异。
- **值内反引号被剥离**：Typesense 无反引号转义语法，含反引号的值被剥除该
  字符（堵死注入面的同时损失该字符）。
- **幂等删除集合**：DeleteCollection 对不存在的集合返回成功（服务端 404
  被容错），便于清理残留。
- **向量检索**（v27+ embedding 字段 / hybrid search）暂未封装，后续按需在
  `*_vector.go` 分层文件中接入。

## 测试

```bash
# 离线单测（fake client + 纯单测，无需服务端）
go test ./...

# 集成测试（需本地 Typesense）
docker run -d --name typesense-it -p 8108:8108 \
    -e TYPESENSE_API_KEY=devkey -e TYPESENSE_DATA_DIR=/data \
    typesense/typesense:30.2
KRATOS_IT=1 TYPESENSE_HTTP_ADDR=http://127.0.0.1:8108 TYPESENSE_API_KEY=devkey \
    go test ./... -run Integration
```

集成覆盖：集合生命周期（幂等建集合/schema 扩展/重复创建冲突）、文档
CRUD + 检索 + 按过滤更新/删除 + 批量导入、租户读写全链路。

## 依赖

| 模块 | 用途 |
|------|------|
| `github.com/typesense/typesense-go/v4` | 官方 SDK（v4.0.0-rc.2，配 Server 30.x） |
| `github.com/tx7do/go-crud/api` | pagination v1 protobuf 契约 |
| `github.com/tx7do/go-crud/pagination` | 共享分页器 / 过滤转换 / 排序转换 / token codec |
| `github.com/tx7do/go-crud/viewer` | 身份上下文与租户强制 |
| `github.com/tx7do/go-utils/mapper` | DTO ↔ Entity 复制映射 |
| `github.com/tx7do/go-wind` | log / errors 基建 |
