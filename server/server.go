package server

import (
	"context"
	"log"
	"net"
	"net/http"
	"sync/atomic"

	"g.tesamc.com/IT/keeper/server/xhandle"
	"g.tesamc.com/IT/keeper/server/xheartbeat"

	"github.com/VictoriaMetrics/metrics"
	"github.com/julienschmidt/httprouter"

	"google.golang.org/grpc"
	"google.golang.org/grpc/grpclog"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/keeper/server/cluster/raft"
	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xnet/xhttp"

	"github.com/soheilhy/cmux"
)

type Server struct {
	isServing int64

	cfg *config.Config

	ctx context.Context

	mux     cmux.CMux
	grpcSvr *grpc.Server
	httpSvr *xhttp.Server
	cluster cluster.Cluster

	delQ DelQueue

	// For async extent heartbeat.
	hbStreams *xheartbeat.HeartbeatStreams
}

func Create(ctx context.Context, cfg *config.Config, builders ...xhandle.HandlerBuilder) (s *Server, err error) {

	err = cfg.Adjust()
	if err != nil {
		return
	}

	s = &Server{
		cfg: cfg,
		ctx: ctx,
	}

	s.httpSvr = xhttp.NewServer(&xhttp.ServerConfig{
		Address: cfg.App.ServerAddr,
	})
	// Add prometheus metrics handler.
	s.httpSvr.AddHandler(http.MethodGet, "/v1/metrics", func(w http.ResponseWriter, req *http.Request, params httprouter.Params) {
		metrics.WritePrometheus(w, false)
	})

	if len(builders) != 0 {
		err = xhandle.registerHandler(ctx, s, builders...)
		if err != nil {
			return nil, err
		}
	}

	grpclog.SetLoggerV2(xlog.GetGRPCLoggerV2()) // Using my own log.

	gs := xhandle.registerGRPC(s)
	s.grpcSvr = gs

	c, err := raft.NewRaftCluster(&cfg.Raft)
	if err != nil {
		return nil, err
	}
	s.cluster = c

	return s, nil
}

func (s *Server) Run() error {

	if err := s.start(); err != nil {
		return err
	}

	xlog.Info("server is running")
	return nil
}

func (s *Server) start() error {

	if !atomic.CompareAndSwapInt64(&s.isServing, 0, 1) {
		// server is already closed
		return nil
	}

	err := s.cluster.Start()
	if err != nil {
		return err
	}

	s.serve()

	return nil
}

// serve starts Server's rpc service.
func (s *Server) serve() {
	l, err := net.Listen("tcp", s.cfg.App.ServerAddr)
	if err != nil {
		log.Fatal(err)
	}

	m := cmux.New(l)
	s.mux = cmux.New(l)

	// Match connections in order:
	// First grpc, otherwise HTTP/1.
	grpcL := m.Match(cmux.HTTP2()) // GRPC are using HTTP/2.
	httpL := m.Match(cmux.Any())

	go s.grpcSvr.Serve(grpcL)
	go s.httpSvr.SVR.Serve(httpL)

	// Start serving!
	go func() {
		_ = m.Serve()
	}()

}

func (s *Server) Close() {
	if !atomic.CompareAndSwapInt64(&s.isServing, 1, 0) {
		// server is already closed
		return
	}

	xlog.Info("closing server")

	s.grpcSvr.GracefulStop()
	s.httpSvr.Close()
	s.cluster.Stop()
	s.mux.Close()

	xlog.Info("server closed")
}

// IsClosed checks whether server is closed or not.
func (s *Server) IsClosed() bool {
	return atomic.LoadInt64(&s.isServing) == 0
}
