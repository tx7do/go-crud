module github.com/tx7do/go-crud/pagination

go 1.26.11

replace github.com/tx7do/go-crud/api => ../api

require (
	github.com/google/go-cmp v0.7.0
	github.com/tx7do/go-crud/api v0.0.7
	github.com/tx7do/go-utils v1.1.46
	github.com/tx7do/go-wind-plugins/encoding v0.0.1
	github.com/tx7do/go-wind-plugins/encoding/json v0.0.1
	go.einride.tech/aip v0.87.0
	google.golang.org/genproto/googleapis/api v0.0.0-20261221170044-6871568f69e5
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/google/gnostic v0.7.1 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261221170044-6871568f69e5 // indirect
)
