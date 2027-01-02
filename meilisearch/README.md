# Meilisearch Package

[![codecov](https://codecov.io/gh/tx7do/go-crud/graph/badge.svg?token=UJ6GE6WMNE)](https://codecov.io/gh/tx7do/go-crud)

基于官方 `github.com/meilisearch/meilisearch-go` 的 Meilisearch 数据访问层封装，
与 entgo / gorm / mongodb 等模块同级的泛型 DAL 封装。

Meilisearch 是开箱即用的全文搜索引擎：文档按索引存储，检索面为关键词
相关性排序 + 可选 facet 分布 + 高亮。本模块提供统一契约的 CRUD / 分页
列表（browse 文档端点，精确 Total）、全文检索扩展 API（q + 高亮 + Facet）、
索引设置管理与租户行级强制，并把 Meilisearch 的异步任务同步化为
「等待终态再返回」的写入语义。

## 特性

- **统一数据访问契约**：`Repository[DTO, ENTITY]` + `mapper.CopierMapper`，
  与 mongodb / opensearch 等模块同构的 `ListWithPaging` / `ListWithPagination` /
  `Get` / `Create` / `Update` / `Delete` / `Count` / `Exists` 方法面；
- **精确总数列表**：列表/计数走 `/documents` 浏览端点（Filter/Sort/Fields），
  `Total` 为精确值（不同于 search 端点的估算 `estimatedTotalHits`）；
- **全文检索扩展 API**：`SearchWithPaging(ctx, q, req, opts...)` 支持关键词
  相关性检索 + 结构化过滤 + 高亮（`_formatted`）+ Facet 分布 + 匹配策略等；
- **三种分页**：Offset / Page（服务端 `page/hitsPerPage`，精确 totalHits）/
  Token（共享 HMAC 签名游标，`id > last_id` keyset 续页）；
- **结构化过滤**：28 算子中的 Meilisearch 原生交集（`=` `!=` `>` `>=` `<` `<=`
  `IN` `NOT IN` `BETWEEN` `IS NULL` `IS NOT NULL` `EXISTS`）+ 值与属性名
  全量转义（v1.4+ 反斜杠转义语法，杜绝过滤器注入）；
- **异步任务同步化**：写入（增删改）默认等待任务终态（`WaitForTask`），
  任务失败映射为 `ErrTaskFailed`；`WithWaitForWrite(false)` 退回原生异步语义；
- **多租户强制**（fail-closed）：实体嵌入 `meilisearch/mixin.TenantID` 即启用，
  写入强制覆盖 tenant_id，读路径服务端注入 `tenant_id` 过滤 +
  命中后客户端校验（异租户文档折叠为未找到，无存在性泄露）；
- **索引设置管理**：filterable / sortable / searchable / displayed attributes
  与 maxTotalHits，过滤排序的前置条件一站式配置；
- **可伪造测试**：SDK 的 `ServiceManager` / `IndexManager` 均为接口，
  `WithServiceManager` 注入伪造实现即可全离线覆盖 Repository 路径。

## Docker 部署

```bash
docker pull getmeili/meilisearch:latest
docker run -itd --name meilisearch \
    -p 7700:7700 \
    -e MEILI_MASTER_KEY=masterKey \
    -v $(pwd)/meili_data:/meili_data \
    getmeili/meilisearch:latest \
    /meilisearch --http-addr 0.0.0.0:7700 --master-key masterKey
```

- HTTP API：`http://localhost:7700`
- 无保护模式（仅本地开发）：去掉 `--master-key` 参数与 `MEILI_MASTER_KEY` 环境变量

## 快速开始

### 1. 安装依赖

```bash
go get github.com/tx7do/go-crud/meilisearch
```

### 2. 定义 Entity（含租户 mixin）与 DTO

```go
import (
	"github.com/tx7do/go-crud/meilisearch/mixin"
)

// Entity：json 标签即文档字段名；主键默认字段为 id（可用 WithPrimaryKey 调整）。
// 嵌入 mixin.TenantID 即启用租户隔离（文档字段 tenant_id）。
type ArticleEntity struct {
	ID      int64  `json:"id"`
	Title   string `json:"title"`
	Status  string `json:"status"`
	mixin.TenantID
}

type ArticleDTO struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
}
```

### 3. 创建 Client 与 Repository

```go
client, err := meilisearch.NewClient(
	meilisearch.WithHost("http://127.0.0.1:7700"),
	meilisearch.WithAPIKey("masterKey"),
)
if err != nil {
	panic(err)
}
defer client.Close()

// 索引与设置（过滤/排序的前置条件，设置是异步任务，内部已等待终态）
_ = client.EnsureIndex(ctx, "articles", "id")
_ = client.UpdateFilterableAttributes(ctx, "articles", []any{"tenant_id", "status"})
_ = client.UpdateSortableAttributes(ctx, "articles", []string{"id", "createdAt"})

repo := meilisearch.NewRepository[ArticleDTO, ArticleEntity](
	client, "articles",
	mapper.NewCopierMapper[ArticleDTO, ArticleEntity](),
	nil,
)
// 如需实验性 CONTAINS / STARTS WITH / ENDS WITH 算子（要求服务端开启对应特性）：
// repo = repo.WithStructuredFilter(
//     filter.NewStructuredFilter().WithExperimentalSubString(true),
// )
```

### 4. 写入 / 读取 / 删除

```go
// 创建（同步等待任务终态；租户视图下强制覆盖 tenant_id）
created, err := repo.Create(ctx, &ArticleDTO{ID: 1, Title: "太空电梯", Status: "open"})

// 批量创建
_, _ = repo.BatchCreate(ctx, []*ArticleDTO{created})

// 按过滤取单条
qb := query.NewQueryBuilder()
qb.SetEqual("status", "open")
dto, err := repo.Get(ctx, qb, nil)

// 按主键直读
dto, err = repo.GetByID(ctx, "1", nil)

// 分页列表（browse 端点，精确 Total）
items, total, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{
	Page:     ptr(uint32(1)),
	PageSize: ptr(uint32(10)),
})

// 按过滤部分更新（按主键批量提交；非原子，见「局限与边界」）
_, err = repo.Update(ctx, qb, map[string]any{"status": "closed"})

// 按主键部分更新
_, err = repo.UpdateByID(ctx, "1", map[string]any{"status": "closed"})

// 统计 / 存在性（精确）
total, err := repo.Count(ctx, qb)
ok, err := repo.Exists(ctx, qb)

// 删除（按过滤 / 按主键；等待任务终态）
deleted, err := repo.Delete(ctx, qb)
err = repo.DeleteByID(ctx, "1")
```

### 5. 全文检索（q + 高亮 + Facet）

```go
result, err := repo.SearchWithPaging(ctx, "太空电梯", &paginationV1.PagingRequest{
	Page:     ptr(uint32(1)),
	PageSize: ptr(uint32(10)),
	FilteringType: &paginationV1.PagingRequest_FilterExpr{FilterExpr: &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{{
			Field:      "status",
			Op:         paginationV1.Operator_EQ,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
		}},
	}},
},
	meilisearch.WithHighlight([]string{"title", "body"}, "<em>", "</em>"),
	meilisearch.WithFacets("status", "category"),
	meilisearch.WithMatchingStrategy(meilisearch.Last),
)
// result.Items       []*DTO
// result.Total       page 分页 → 精确 totalHits；offset 分页 → 估算 estimatedTotalHits
// result.TotalIsExact
// result.FacetDistribution  facet 名 → 值 → 计数
// result.RawHits     原始命中（含 _formatted 高亮变体）
// result.Response    SDK 原始响应（processingTimeMs 等）
```

### 6. 游标分页（Token）

```go
// 首页：token 为空，仅按 pageSize 取数
req := &paginationV1.PagingRequest{Token: ptr(""), Offset: ptr(uint64(20))}
items, total, err := repo.ListWithPaging(ctx, req)

// 下一页：token 由服务层基于上一页末行 ID 生成（共享 pagination.EncodeAndSign）
req.Token = ptr(pagination.EncodeAndSign(lastID, pagination.TokenSecret()))
```

## 租户隔离

| 路径 | 机制 |
|------|------|
| Create / BatchCreate | 实体嵌入 `mixin.TenantID` 后，`viewer.EnforceOnScopedInstance` 强制覆盖 tenant_id |
| List / Get / Count / Exists / Search | `InjectTenantFilterIntoBuilder` 服务端注入 `tenant_id = <tid>` 过滤 |
| GetByID / Get（命中后） | 客户端校验命中租户；不一致折叠为 `ErrDocumentNotFound`（无存在性泄露） |
| Delete / Update | 过滤器注入租户谓词后才提交 |

缺 ViewerContext → 中止（fail-closed，`viewer.ErrMissingViewer`）；
平台/系统视图 → 放行；租户业务视图 → 强制。

## API 参考

### Client

| 方法 | 说明 |
|------|------|
| `NewClient(opts...)` | 创建客户端（lazy 连接；`WithServiceManager` 注入伪造实现） |
| `CheckConnect()` | 健康探测（3s 短超时） |
| `Version(ctx)` | 服务端版本 |
| `IndexExists / EnsureIndex / CreateIndex / DeleteIndex` | 索引生命周期（等待任务终态） |
| `PrimaryKey(ctx, uid)` | 主键探测：模块配置 → 索引配置 → `"id"`（按 uid 缓存） |
| `AddDocuments / UpdateDocuments` | 文档写入（异步，返回 `*TaskInfo`） |
| `GetDocument / GetDocuments` | 单文档直读 / 浏览列表（精确 Total） |
| `Search(ctx, uid, req)` | 全文检索 |
| `DeleteDocument / DeleteDocuments / DeleteDocumentsByFilter` | 删除（异步，返回 `*TaskInfo`） |
| `WaitForTask(ctx, uid)` | 等待任务终态（模块间隔/超时配置；failed/canceled → `ErrTaskFailed`） |
| `UpdateFilterableAttributes / UpdateSortableAttributes / UpdateSearchableAttributes / UpdateDisplayedAttributes` | 索引设置（等待任务终态） |
| `UpdatePaginationMaxTotalHits` | 调高 `maxTotalHits`（默认 1000） |
| `GetSettings` | 读取索引设置 |

### Repository

| 方法 | 说明 |
|------|------|
| `ListWithPaging(ctx, *PagingRequest)` | 过滤列表（Page/Offset/Token 三种分页，精确 Total） |
| `ListWithPagination(ctx, *PaginationRequest)` | 同上（结构化 oneof 分页） |
| `Get(ctx, qb, viewMask)` | 按过滤取单条（无命中 → `ErrDocumentNotFound`） |
| `GetByID(ctx, id, viewMask)` | 按主键直读 |
| `Create / BatchCreate` | 写入（add-or-replace，等待任务终态） |
| `Update(ctx, qb, patch)` | 按过滤部分更新全部命中（上限 100 条，非原子） |
| `UpdateByID(ctx, id, patch)` | 按主键部分更新（add-or-update） |
| `Delete(ctx, qb) (int64, error)` | 按过滤删除（返回删除数；空过滤器 fail-closed） |
| `DeleteByID(ctx, id)` | 按主键删除 |
| `Count(ctx, qb) / Exists(ctx, qb)` | 精确计数 / 存在性 |
| `SearchWithPaging(ctx, q, req, opts...)` | 全文检索（高亮 / Facet / 匹配策略 / 相关性阈值） |

### 算子映射（filter 子包）

| FilterExpr 算子 | Meilisearch 表达式 | 备注 |
|-----------------|--------------------|------|
| EQ / EXACT / IEXACT | `field = v` | Meilisearch 字符串比较本身大小写不敏感 |
| NEQ | `field != v` | |
| IN / NIN | `field IN [...]` / `NOT IN [...]` | 空 IN → 恒假；空 NIN → 无约束 |
| GT / GTE / LT / LTE | `field > v` 等 | v1.15+ 支持字符串字典序 |
| BETWEEN | `field a TO b` | 两端闭区间 |
| IS_NULL / IS_NOT_NULL | `IS NULL` / `IS NOT NULL` | |
| EXISTS | `field EXISTS` | |
| CONTAINS / STARTS WITH / ENDS WITH | 原生实验语法 | 默认关闭（`ErrUnsupportedOperator`），`WithExperimentalSubString(true)` 开启 |
| LIKE / REGEXP / SEARCH / JSON_CONTAINS / ARRAY_CONTAINS | 不支持 | 明确报错；全文关键词走 q 参数 |

## 局限与边界

- **maxTotalHits**：offset 与 page 分页都受服务端 `maxTotalHits` 约束（默认
  1000）。`no_paging` 兜底行数为 10000，需要先调高设置
  （`UpdatePaginationMaxTotalHits`），否则服务端拒绝深分页请求。
- **Total 语义**：browse 列表（`ListWithPaging` 等）精确；`SearchWithPaging`
  中 page 分页精确（`totalHits`）、offset/token 分页估算（`estimatedTotalHits`）。
- **无原子按过滤更新**：`Update(ctx, qb, patch)` 实现为「浏览命中主键 →
  按主键批量部分更新」，命中上限 100 条；并发写入下存在中间态。
- **UpdateByID 主键类型**：按字面量推断（整数 → 数值主键，其余 → 字符串）；
  字符串主键恰为纯数字的场景请改用 `Update` 按过滤更新。
- **实验性子串算子**：CONTAINS / STARTS WITH / ENDS WITH 需服务端启用对应
  experimental 特性（默认关闭）。
- **无 DatePart / JSON 路径 / 正则过滤**：与 mongodb 模块一致，DatePart
  静默忽略；正则/通配/JSON 子路径过滤无对应语义，明确报错。
- **排序与过滤是设置先行**：字段必须在 `sortableAttributes` / `filterableAttributes`
  中，否则服务端以 `invalid_*` 错误拒绝（本模块映射为 `ErrInvalidFilter`）。
- **Meilisearch 侧向量检索**（hybrid / embedders）暂未封装，后续按需在
  `*_vector.go` 分层文件中接入（对齐 opensearch 模块的分层方式）。

## 测试

```bash
# 离线单测（fake client + 纯单测，无需服务端）
go test ./...

# 集成测试（需本地 Meilisearch）
docker run -d --name meili-it -p 7700:7700 -e MEILI_MASTER_KEY=masterKey \
    getmeili/meilisearch:latest /meilisearch --master-key masterKey
KRATOS_IT=1 MEILI_HTTP_ADDR=http://127.0.0.1:7700 MEILI_MASTER_KEY=masterKey \
    go test ./... -run Integration
```

集成覆盖：索引生命周期、文档 CRUD + 浏览 + 检索 + 按过滤删除、
租户读写全链路。

## 依赖

| 模块 | 用途 |
|------|------|
| `github.com/meilisearch/meilisearch-go` | 官方 SDK（ServiceManager / IndexManager 接口） |
| `github.com/tx7do/go-crud/api` | pagination v1 protobuf 契约 |
| `github.com/tx7do/go-crud/pagination` | 共享分页器 / 过滤转换 / 排序转换 / token codec |
| `github.com/tx7do/go-crud/viewer` | 身份上下文与租户强制 |
| `github.com/tx7do/go-utils/mapper` | DTO ↔ Entity 复制映射 |
| `github.com/tx7do/go-wind` | log / errors 基建 |
