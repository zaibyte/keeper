package server

import (
	"context"
	"errors"
	"path"
	"sync"

	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zaipkg/xnet/xhttp"
	"github.com/julienschmidt/httprouter"
)

type Server struct {
	isServing int64

	cfg *config.Config

	ctx              context.Context
	serverLoopCtx    context.Context
	serverLoopCancel func()
	serverLoopWg     sync.WaitGroup

	httpSvr *xhttp.Server
}

// HandlerBuilder builds a server HTTP handler.
type HandlerBuilder func(context.Context, *Server) (httprouter.Handle, ServiceGroup, error)

// ServiceGroup used to register the service.
type ServiceGroup struct {
	Name    string
	Version string
	IsCore  bool
	Path    string
	Method  string
}

const (
	// CorePath the core group, is at REST path `/kp/api/v1`.
	CorePath = "/kp/api/v1"
	// ExtensionsPath the named groups are REST at `/kp/apis/{GROUP_NAME}/{Version}`.
	ExtensionsPath = "/kp/apis"
)

var (
	ErrInvalidAPI = errors.New("invalid api")
)

func registerHandler(ctx context.Context, svr *Server, builders ...HandlerBuilder) error {

	hsvr := svr.httpSvr

	for _, build := range builders {
		handler, info, err := build(ctx, svr)
		if err != nil {
			return err
		}
		if !info.IsCore && len(info.Path) == 0 && (len(info.Name) == 0 || len(info.Version) == 0) || info.Method == "" {
			return ErrInvalidAPI
		}
		var pathPrefix string
		if info.IsCore {
			pathPrefix = CorePath
		} else {
			pathPrefix = path.Join(ExtensionsPath, info.Name, info.Version)
		}
		hsvr.AddHandler(info.Method, path.Join(pathPrefix, info.Path), handler)
	}

	return nil
}

func Create(ctx context.Context, cfg *config.Config, builders ...HandlerBuilder) (s *Server, err error) {
	s = &Server{
		cfg: cfg,
		ctx: ctx,
	}

	s.httpSvr = xhttp.NewServer(&xhttp.ServerConfig{
		Address: cfg.App.HTTPServerAddr,
	})

	if len(builders) != 0 {
		err = registerHandler(ctx, s, builders...)
		if err != nil {
			return nil, err
		}
	}

	return s, nil
}

func (s *Server) Run() error {
	return nil
}

func (s *Server) Close() {

}
