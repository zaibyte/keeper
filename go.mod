module g.tesamc.com/IT/keeper

go 1.16

require (
	g.tesamc.com/IT/zaipkg v0.0.0-20210221102003-7de4fb06bd59
	g.tesamc.com/IT/zproto v0.0.0-20210114071438-1018be4c55d3
	github.com/VictoriaMetrics/metrics v1.12.3
	github.com/cockroachdb/errors v1.8.1 // indirect
	github.com/gogo/protobuf v1.3.2
	github.com/julienschmidt/httprouter v1.2.0
	github.com/kr/text v0.2.0 // indirect
	github.com/lni/dragonboat/v3 v3.3.4
	github.com/soheilhy/cmux v0.1.5
	github.com/stretchr/testify v1.6.1
	github.com/templexxx/tsc v0.0.3
	golang.org/x/exp v0.0.0-20201210212021-a20c86df00b4 // indirect
	gonum.org/v1/gonum v0.9.2
	google.golang.org/genproto v0.0.0-20200526211855-cb27e3aa2013 // indirect
	google.golang.org/grpc v1.29.1
)

// TODO GitLAB proxy issues
replace (
	g.tesamc.com/IT/zaipkg v0.0.0-20210221102003-7de4fb06bd59 => ../zaipkg
	g.tesamc.com/IT/zproto v0.0.0-20210114071438-1018be4c55d3 => ../zproto
)
