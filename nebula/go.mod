module github.com/tx7do/go-crud/nebula

go 1.26.3

replace github.com/tx7do/go-crud/viewer => ../viewer

replace github.com/tx7do/go-crud => ../

require (
	github.com/stretchr/testify v1.10.0
	github.com/tx7do/go-crud/viewer v0.0.10
	github.com/tx7do/go-utils/mapper v0.0.4
	github.com/tx7do/go-wind v0.0.3
	github.com/vesoft-inc/nebula-go/v3 v3.8.0
)

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/jinzhu/copier v0.4.0 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/vesoft-inc/fbthrift v0.0.0-20230214024353-fa2f34755b28 // indirect
	golang.org/x/net v0.17.0 // indirect
	golang.org/x/text v0.13.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
