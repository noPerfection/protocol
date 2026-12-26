module github.com/ara-foundation/protocol/test

go 1.25.0

require (
	github.com/ara-foundation/datatype v0.1.0
	github.com/ara-foundation/protocol/client v0.0.0
	github.com/ara-foundation/protocol/handler v0.0.0
	github.com/ara-foundation/protocol/message v0.0.0
	github.com/stretchr/testify v1.11.1
)

require (
	github.com/ara-foundation/log v0.1.0 // indirect
	github.com/ara-foundation/mushroom v1.0.0 // indirect
	github.com/aymanbagabas/go-osc52/v2 v2.0.1 // indirect
	github.com/charmbracelet/lipgloss v0.8.0 // indirect
	github.com/charmbracelet/log v0.2.4 // indirect
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/go-logfmt/logfmt v0.6.0 // indirect
	github.com/lucasb-eyer/go-colorful v1.2.0 // indirect
	github.com/mattn/go-isatty v0.0.19 // indirect
	github.com/mattn/go-runewidth v0.0.15 // indirect
	github.com/muesli/clusters v0.0.0-20200529215643-2700303c1762 // indirect
	github.com/muesli/gamut v0.3.1 // indirect
	github.com/muesli/kmeans v0.3.1 // indirect
	github.com/muesli/reflow v0.3.0 // indirect
	github.com/muesli/termenv v0.15.2 // indirect
	github.com/pebbe/zmq4 v1.2.10 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/rivo/uniseg v0.4.4 // indirect
	github.com/xrash/smetrics v0.0.0-20201216005158-039620a65673 // indirect
	golang.org/x/sys v0.46.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace (
	github.com/ara-foundation/datatype => ../../datatype
	github.com/ara-foundation/log => ../../log
	github.com/ara-foundation/mushroom => ../../mushroom
	github.com/ara-foundation/protocol/client => ../client
	github.com/ara-foundation/protocol/handler => ../handler
	github.com/ara-foundation/protocol/message => ../message
)
