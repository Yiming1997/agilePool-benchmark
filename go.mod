module github.com/Yiming1997/agilePool-benchmark

go 1.23.4

require (
	github.com/Yiming1997/agilePool/v2 v2.0.1
	github.com/alitto/pond/v2 v2.7.1
	github.com/devchat-ai/gopool v0.0.0
	github.com/panjf2000/ants/v2 v2.12.1
)

replace github.com/devchat-ai/gopool => ../gopool

require golang.org/x/sync v0.11.0

require github.com/Yiming1997/agilePool v1.5.0 // indirect
