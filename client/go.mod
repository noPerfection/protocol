module github.com/ara-foundation/protocol/client

go 1.19

require github.com/stretchr/testify v1.11.1

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

require (
	github.com/ara-foundation/datatype v0.1.0
	github.com/ara-foundation/protocol/message v0.0.0
	github.com/pebbe/zmq4 v1.2.10
)

replace (
	github.com/ara-foundation/datatype => ../../datatype
	github.com/ara-foundation/protocol/message => ../message
)
