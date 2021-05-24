package xhandle

import (
	"context"
	"errors"
	"path"

	"g.tesamc.com/IT/keeper/server"

	"github.com/julienschmidt/httprouter"
)

// Handler is a helper to export methods to handle API/RPC requests.
type Handler struct {
	s *server.Server
}

// HandlerBuilder builds a server HTTP handler.
type HandlerBuilder func(context.Context, *server.Server) (httprouter.Handle, ServiceGroup, error)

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

func registerHandler(ctx context.Context, svr *server.Server, builders ...HandlerBuilder) error {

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
