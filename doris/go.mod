module github.com/tx7do/go-crud/doris

go 1.26.11

replace github.com/tx7do/go-crud/api => ../api

replace github.com/tx7do/go-crud/pagination => ../pagination

replace github.com/tx7do/go-crud/viewer => ../viewer

replace github.com/tx7do/go-crud/vector => ../vector

require (
	github.com/DATA-DOG/go-sqlmock v1.5.2
	github.com/go-sql-driver/mysql v1.11.0
	github.com/jmoiron/sqlx v1.4.0
	github.com/stretchr/testify v1.12.1
	github.com/tx7do/go-crud/api v0.0.7
	github.com/tx7do/go-crud/pagination v0.1.0
	github.com/tx7do/go-crud/vector v0.0.1
	github.com/tx7do/go-crud/viewer v0.0.9
	github.com/tx7do/go-utils v1.1.46
	github.com/tx7do/go-utils/mapper v0.0.4
	github.com/tx7do/go-wind v0.0.3
	github.com/tx7do/go-wind-plugins/encoding v0.0.1
	google.golang.org/protobuf v1.36.12
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/google/gnostic v0.7.1 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jinzhu/copier v0.4.0 // indirect
	github.com/tx7do/go-wind-plugins/encoding/json v0.0.1 // indirect
	go.einride.tech/aip v0.87.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261221170044-6871568f69e5 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261221170044-6871568f69e5 // indirect
)

replace github.com/tx7do/go-crud => ../
