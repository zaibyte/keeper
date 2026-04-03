package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zaibyte/keeper/pkg/config"
	"github.com/zaibyte/keeper/pkg/meta"
	"github.com/zaibyte/keeper/pkg/meta/raft"
	"github.com/zaibyte/zaipkg/xlog"
	"github.com/zaibyte/zaipkg/xnet/xhttp"

	"github.com/VictoriaMetrics/metrics"
	"github.com/julienschmidt/httprouter"
	"github.com/soheilhy/cmux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/grpclog"
)

type Server struct {
	isServing int64

	cfg *config.Config

	clusterID uint64 // Backend raft cluster ID.

	ctx context.Context
	wg  *sync.WaitGroup

	mux     cmux.CMux
	grpcSvr *grpc.Server
	httpSvr *xhttp.Server

	delQ DelQueue

	metaC       meta.Client
	mCache      *metaCache
	metaLock    sync.Mutex
	extDiskSize map[uint16]uint64
}

// Create creates keeper server.
func Create(ctx context.Context, cfg *config.Config) (s *Server, err error) {

	err = cfg.Adjust()
	if err != nil {
		return
	}

	s = &Server{
		cfg:       cfg,
		ctx:       ctx,
		clusterID: cfg.Raft.RaftNode.ClusterID,
	}

	s.httpSvr = xhttp.NewServer(&xhttp.ServerConfig{
		Address: cfg.App.ServerAddr,
	})
	// Add prometheus metrics handler.
	s.httpSvr.AddHandler(http.MethodGet, "/v1/metrics", func(w http.ResponseWriter, req *http.Request, params httprouter.Params) {
		metrics.WritePrometheus(w, false)
	})

	grpclog.SetLoggerV2(xlog.GetGRPCLoggerV2()) // Using my own log.

	gs := registerGRPC(s)
	s.grpcSvr = gs

	c, err := raft.New(cfg.Raft.RaftNode.ClusterID, cfg.App.InstanceID, &cfg.Raft)
	if err != nil {
		return nil, err
	}
	s.metaC = c

	s.mCache = newMetaCache()

	s.extDiskSize = make(map[uint16]uint64)

	s.wg = new(sync.WaitGroup)

	s.delQ = NewDelQueueFast(s.ctx, s.wg, s.metaC)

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

	err := s.metaC.Start()
	if err != nil {
		return err
	}

	for {
		p, err2 := s.metaC.PutZBufParams(context.Background(), s.cfg.ZBuf.Params)
		if err2 != nil {
			xlog.Warn(fmt.Sprintf("failed to put zbuf params at starting: %s", err2.Error()))
			time.Sleep(5 * time.Second)
			continue
		}
		s.cfg.ZBuf.Params = p
		break
	}

	for ev, p := range s.cfg.ZBuf.Params.ExtsParams {
		s.extDiskSize[uint16(ev)] = p.DiskSize
	}

	s.wg.Add(2)

	go func() {
		s.delQ.Do()
	}()

	go func() {
		s.backgroundCheckLoop()
	}()

	s.serve()

	return nil
}

func (s *Server) backgroundCheckLoop() {
	defer s.wg.Done()

	for {
		cnt := s.makeNewGroup() // Before waiting interval, checking at starting.
		if cnt == 0 {
			break
		}
		time.Sleep(10 * time.Second)
	}
	xlog.Info("has enough writable groups at starting")

	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	ticker1 := time.NewTicker(defaultGroupCheckingInterval)
	ticker2 := time.NewTicker(defaultZBufConnectedCheckInterval)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker1.C:
			s.makeNewGroup()
		case <-ticker2.C:
			s.checkZBufConnected()
		}
	}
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

	go func() {
		_ = s.grpcSvr.Serve(grpcL)
	}()
	go func() {
		_ = s.httpSvr.SVR.Serve(httpL)
	}()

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
	s.metaC.Stop()
	s.mux.Close()

	s.wg.Wait()

	xlog.Info("server closed")
}

// IsClosed checks whether server is closed or not.
func (s *Server) IsClosed() bool {
	return atomic.LoadInt64(&s.isServing) == 0
}
