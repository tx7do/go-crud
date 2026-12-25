module github.com/tx7do/go-crud/opensearch

go 1.26.11

replace github.com/tx7do/go-crud/api => ../api

replace github.com/tx7do/go-crud/pagination => ../pagination

replace github.com/tx7do/go-crud/vector => ../vector

require (
	github.com/opensearch-project/opensearch-go/v4 v4.8.3
	github.com/stretchr/testify v1.12.1
	github.com/tx7do/go-crud/api v0.0.7
	github.com/tx7do/go-crud/pagination v0.1.0
	github.com/tx7do/go-crud/vector v0.0.1
	github.com/tx7do/go-utils v1.1.46
	github.com/tx7do/go-wind v0.0.3
	github.com/tx7do/go-wind-plugins/encoding v0.0.1
	github.com/tx7do/go-wind-plugins/encoding/json v0.0.1
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/google/gnostic v0.7.1 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	go.einride.tech/aip v0.87.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261221170044-6871568f69e5 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261221170044-6871568f69e5 // indirect
)

replace github.com/tx7do/go-crud => ../
