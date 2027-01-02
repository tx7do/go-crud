# nebula

[![codecov](https://codecov.io/gh/tx7do/go-crud/graph/badge.svg?token=UJ6GE6WMNE)](https://codecov.io/gh/tx7do/go-crud)

基于 [NebulaGraph](https://nebula-graph.com.cn) v3 的图数据库数据访问层封装（官方 Go 客户端 `github.com/vesoft-inc/nebula-go/v3`），提供节点 CRUD（tag 即表、VID 即行身份）、属性级多租户隔离与 nGQL 字面量转义防护。

## 特性

- **与 neo4j 同级的图数据库 DAL 封装**：聚焦节点级 CRUD（`Create` / `BatchCreate` / `GetByID` / `GetByIDs` / `UpdateByVID` / `DeleteByVID` / `DeleteByVIDs` / `Query` / `Count` / `Exists`）
- **自动 Tag 建表**：首次写入时自动执行 `CREATE TAG IF NOT EXISTS`（属性集从实体 `json` 标签派生，仅标量字段，进程内缓存）
- **nGQL 注入防护**：标识符（tag/属性/space）安全校验与反引号归一，字符串/VID 转义单引号与反斜杠，剥离控制字符
- **多租户强制（fail-closed）**：实体嵌入 `nebula/mixin.TenantID` 自动启用，写路径强制覆盖 `tenant_id`，`LOOKUP` 注入 `tenant_id == N`，`FETCH` / `Query` / `Delete` 解码后逐行纵深校验，异租户折叠为 `ErrDocumentNotFound`
- **离线可测**：通过 `sessionExecutor` 接口与 `WithSessionExecutor` 注入记录型替身，无需真实服务端

## 前提约定

- 图空间（space）需由调用方预先创建，且使用字符串 VID（`vid_type = FIXED_STRING(...)`）。
- 本模块不管理 space 生命周期。
- `Query` / `Count` / `Exists` 使用 `LOOKUP ON <tag>`，需要服务端为对应 tag 创建索引（`CREATE TAG INDEX`）。

## 快速开始

```go
package main

import (
	"context"

	"github.com/tx7do/go-utils/mapper"

	"github.com/tx7do/go-crud/nebula"
	"github.com/tx7do/go-crud/nebula/mixin"
)

type PersonDTO struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Age      int64  `json:"age"`
	TenantID int64  `json:"tenant_id,omitempty"`
}

type PersonEntity struct {
	mixin.TenantID
	ID   string `json:"id"`
	Name string `json:"name"`
	Age  int64  `json:"age"`
}

func main() {
	cli, err := nebula.NewClient(
		nebula.WithHost("127.0.0.1:9669"),
		nebula.WithUsername("root"),
		nebula.WithPassword("nebula"),
		nebula.WithSpace("demo"),
	)
	if err != nil {
		panic(err)
	}
	defer cli.Close()

	repo := nebula.NewRepository[PersonDTO, PersonEntity](
		cli,
		"person",
		mapper.NewCopierMapper[PersonDTO, PersonEntity](),
		nil,
	)

	_, _ = repo.Create(context.Background(), &PersonDTO{
		ID:   "p1",
		Name: "Alice",
		Age:  30,
	})
}
```

## API 概览

| 方法 | nGQL | 说明 |
|------|------|------|
| `Create` | `INSERT VERTEX` | 单节点写入（首次自动 `CREATE TAG IF NOT EXISTS`） |
| `BatchCreate` | `INSERT VERTEX ... VALUES ...` | 批量写入（单条多组 VALUES） |
| `GetByID` / `GetByIDs` | `FETCH PROP ON` | 按 VID 直读，异租户静默过滤 / 单条折叠为 `ErrDocumentNotFound` |
| `UpdateByVID` | `UPDATE VERTEX ON ... SET` | 按 VID 部分更新标量属性（租户视图前置归属校验并保留 `tenant_id`） |
| `DeleteByVID` / `DeleteByVIDs` | `DELETE VERTEX ... WITH EDGE` | 按 VID 删除节点及关联边（租户视图前置归属过滤） |
| `Query` | `LOOKUP ON ... YIELD ...` | 条件查询（可选 `LIMIT`，自动注入租户谓词） |
| `Count` | `LOOKUP ON ... \| YIELD count(*)` | 条件计数 |
| `Exists` | `LOOKUP ON ... \| LIMIT 1` | 存在性判断 |

## 局限与边界

- **无统一分页契约**：与 `neo4j` 同级，不包含 `pagination` / `filter` / `sorting` 子包。
- **仅标量属性**：NebulaGraph tag 属性不支持 slice/map/嵌套结构，编码与建表时会自动跳过。
- **边与图遍历**：仓库聚焦节点 CRUD；边写入、多跳遍历、最短路径请通过 `Client.Execute` 执行原生 nGQL。
- **INDEX 依赖**：`LOOKUP` 需要服务端预建 tag index。
- **字符串转义**：`Query.Where` 由调用方传入，字面量建议经 `QuoteString` / `FormatValue` 处理。

## 测试

```bash
# 离线单元测试
cd nebula && go test -v ./...

# 集成测试（需可用 NebulaGraph 与预建 vid_string space）
KRATOS_IT=1 NEBULA_ADDR=127.0.0.1:9669 NEBULA_SPACE=demo go test -v ./... -run Integration
```

## 依赖

- `github.com/vesoft-inc/nebula-go/v3`
- `github.com/tx7do/go-crud/viewer`
- `github.com/tx7do/go-utils/mapper`
- `github.com/tx7do/go-wind`
