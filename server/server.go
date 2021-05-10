package server

import (
	"context"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"sync/atomic"

	"google.golang.org/grpc/grpclog"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/keeper/server/cluster/raft"
	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/keeper/server/schedule/hbstream"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xnet/xhttp"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"

	"github.com/soheilhy/cmux"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type Server struct {
	isServing int64

	cfg *config.Config

	ctx context.Context

	mux     cmux.CMux
	httpSvr *xhttp.Server
	cluster cluster.Cluster

	delQ DelQueue

	// For async extent heartbeat.
	hbStreams *hbstream.HeartbeatStreams
}

func Create(ctx context.Context, cfg *config.Config, builders ...HandlerBuilder) (s *Server, err error) {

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

	if len(builders) != 0 {
		err = registerHandler(ctx, s, builders...)
		if err != nil {
			return nil, err
		}
	}

	grpclog.SetLoggerV2(xlog.GetGRPCLoggerV2())

	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	s := grpc.NewServer()
	pb.RegisterToUpperServer(s, &server{})
	// Register reflection service on gRPC server.
	reflection.Register(s)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}

	keeperpb.RegisterKEEPERServer(gs, s)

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
	atomic.StoreInt64(&s.isServing, 1)

	l, err := net.Listen("tcp", cfg.App.HTTPServerAddr)
	if err != nil {
		log.Fatal(err)
	}

	// Create a cmux.
	m := cmux.New(l)
	s.mux = cmux.New(l)

	// Match connections in order:
	// First grpc, then HTTP, and otherwise Go RPC/TCP.
	grpcL := m.Match(cmux.HTTP2HeaderField("content-type", "application/grpc"))
	httpL := m.Match(cmux.HTTP1Fast())
	trpcL := m.Match(cmux.Any()) // Any means anything that is not yet matched.

	// Create your protocol servers.
	grpcS := grpc.NewServer()
	grpchello.RegisterGreeterServer(grpcS, &server{})

	httpS := &http.Server{
		Handler: &helloHTTP1Handler{},
	}

	trpcS := rpc.NewServer()
	trpcS.Register(&ExampleRPCRcvr{})

	// Use the muxed listeners for your servers.
	go grpcS.Serve(grpcL)
	go httpS.Serve(httpL)
	go trpcS.Accept(trpcL)

	// Start serving!
	m.Serve()

	s.httpSvr.Start()
	err := s.cluster.Start()
	if err != nil {
		return err
	}
	return nil
}

func (s *Server) Close() {
	if !atomic.CompareAndSwapInt64(&s.isServing, 1, 0) {
		// server is already closed
		return
	}

	xlog.Info("closing server")

	s.httpSvr.Close()
	s.cluster.Stop()
	xlog.Info("server closed")
}

// IsClosed checks whether server is closed or not.
func (s *Server) IsClosed() bool {
	return atomic.LoadInt64(&s.isServing) == 0
}
