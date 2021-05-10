module g.tesamc.com/IT/keeper

go 1.16

require (
	g.tesamc.com/IT/zaipkg v0.0.0-20210221102003-7de4fb06bd59
	g.tesamc.com/IT/zproto v0.0.0-20210114071438-1018be4c55d3
	github.com/VictoriaMetrics/metrics v1.12.3
	github.com/cockroachdb/pebble v0.0.0-20201212194246-100e1a4acbe0 // indirect
	github.com/golang/protobuf v1.4.3 // indirect
	github.com/golang/snappy v0.0.2 // indirect
	github.com/grpc-ecosystem/go-grpc-middleware v1.3.0
	github.com/julienschmidt/httprouter v1.2.0
	github.com/kr/pretty v0.2.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/lni/dragonboat/v3 v3.1.1-0.20201211124920-79d5e54396f7
	github.com/pingcap/errors v0.11.4
	github.com/soheilhy/cmux v0.1.5
	github.com/stretchr/testify v1.6.1
	github.com/templexxx/cpu v0.0.8-0.20210423085042-1c810926b5dd
	github.com/templexxx/tsc v0.0.3
	golang.org/x/exp v0.0.0-20201210212021-a20c86df00b4 // indirect
	google.golang.org/grpc v1.29.1
	google.golang.org/protobuf v1.25.0 // indirect
)

// TODO GitLAB proxy issues
replace (
	g.tesamc.com/IT/zaipkg v0.0.0-20210221102003-7de4fb06bd59 => ../zaipkg
	g.tesamc.com/IT/zproto v0.0.0-20210114071438-1018be4c55d3 => ../zproto
)
