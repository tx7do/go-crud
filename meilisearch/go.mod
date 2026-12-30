module github.com/tx7do/go-crud/meilisearch

go 1.26.11

replace github.com/tx7do/go-crud/api => ../api

replace github.com/tx7do/go-crud/pagination => ../pagination

replace github.com/tx7do/go-crud/viewer => ../viewer

replace github.com/tx7do/go-crud => ../

require (
	github.com/meilisearch/meilisearch-go v0.38.1
	github.com/stretchr/testify v1.12.1
	github.com/tx7do/go-crud/api v0.0.7
	github.com/tx7do/go-crud/pagination v0.1.0
	github.com/tx7do/go-crud/viewer v0.0.9
	github.com/tx7do/go-utils v1.1.46
	github.com/tx7do/go-utils/mapper v0.0.4
	github.com/tx7do/go-wind v0.0.3
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/golang-jwt/jwt/v5 v5.3.1 // indirect
	github.com/google/gnostic v0.7.1 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/jinzhu/copier v0.4.0 // indirect
	github.com/tx7do/go-wind-plugins/encoding v0.0.1 // indirect
	github.com/tx7do/go-wind-plugins/encoding/json v0.0.1 // indirect
	go.einride.tech/aip v0.87.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261221170044-6871568f69e5 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261221170044-6871568f69e5 // indirect
)
