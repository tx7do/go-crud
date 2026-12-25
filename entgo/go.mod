module github.com/tx7do/go-crud/entgo

go 1.26.11

replace github.com/tx7do/go-crud/api => ../api

replace github.com/tx7do/go-crud/pagination => ../pagination

replace github.com/tx7do/go-crud/audit => ../audit

replace github.com/tx7do/go-crud/viewer => ../viewer

replace github.com/tx7do/go-crud/cache => ../cache

require (
	entgo.io/ent v0.14.6
	github.com/XSAM/otelsql v0.44.0
	github.com/google/uuid v1.6.0
	github.com/redis/go-redis/v9 v9.24.1
	github.com/stretchr/testify v1.12.1
	github.com/tx7do/go-crud/api v0.0.7
	github.com/tx7do/go-crud/audit v0.0.4
	github.com/tx7do/go-crud/cache v0.0.2
	github.com/tx7do/go-crud/pagination v0.1.0
	github.com/tx7do/go-crud/viewer v0.0.9
	github.com/tx7do/go-utils v1.1.46
	github.com/tx7do/go-utils/id v0.0.7
	github.com/tx7do/go-utils/mapper v0.0.4
	github.com/tx7do/go-wind v0.0.3
	github.com/tx7do/go-wind-plugins/encoding v0.0.1
	github.com/tx7do/go-wind-plugins/encoding/json v0.0.1
	github.com/xiaoqidun/entps v1.50.1
	go.opentelemetry.io/otel v1.48.0
	google.golang.org/protobuf v1.36.12
)

require (
	ariga.io/atlas v1.4.0 // indirect
	github.com/agext/levenshtein v1.2.3 // indirect
	github.com/apparentlymart/go-textseg/v15 v15.0.0 // indirect
	github.com/apparentlymart/go-textseg/v17 v17.0.1 // indirect
	github.com/bmatcuk/doublestar v1.3.4 // indirect
	github.com/bwmarrin/snowflake v0.3.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-openapi/inflect v1.0.1 // indirect
	github.com/google/gnostic v0.7.1 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/hashicorp/hcl/v2 v2.26.0 // indirect
	github.com/jinzhu/copier v0.4.0 // indirect
	github.com/lithammer/shortuuid/v4 v4.3.0 // indirect
	github.com/mattn/go-isatty v0.0.22 // indirect
	github.com/mitchellh/go-wordwrap v1.0.1 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/rs/xid v1.6.0 // indirect
	github.com/segmentio/ksuid v1.0.4 // indirect
	github.com/sony/sonyflake v1.3.0 // indirect
	github.com/zclconf/go-cty v1.20.1 // indirect
	github.com/zclconf/go-cty-yaml v1.2.0 // indirect
	go.einride.tech/aip v0.87.0 // indirect
	go.mongodb.org/mongo-driver/v2 v2.11.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261221170044-6871568f69e5 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261221170044-6871568f69e5 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.72.3 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
	modernc.org/sqlite v1.50.1 // indirect
)

replace github.com/tx7do/go-crud => ../
