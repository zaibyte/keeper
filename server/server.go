package server

import (
	"context"
	"errors"
	"path"
	"sync"

	"github.com/julienschmidt/httprouter"

	"g.tesamc.com/IT/zaipkg/xnet/xhttp"

	"g.tesamc.com/IT/keeper/server/config"
)

type Server struct {
	isServing int64

	cfg *config.Config

	handler *Handler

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

func registerHandler(ctx context.Context, svr *Server, serviceBuilders ...HandlerBuilder) error {

	hsvr := svr.httpSvr

	for _, build := range serviceBuilders {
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

func Create(ctx context.Context, cfg *config.Config) (s *Server, err error) {
	return nil, nil
}

func (s *Server) Run() error {
	return nil
}

func (s *Server) Close() {

}
