package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"sync"

	"g.tesamc.com/IT/zaipkg/xlog"

	"g.tesamc.com/IT/zaipkg/xnet/xhttp"

	"g.tesamc.com/IT/keeper/server/config"
	"github.com/gorilla/mux"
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
type HandlerBuilder func(context.Context, *Server) (http.Handler, ServiceGroup, error)

// ServiceGroup used to register the service.
type ServiceGroup struct {
	Name       string
	Version    string
	IsCore     bool
	PathPrefix string
}

const (
	// CorePath the core group, is at REST path `/kp/api/v1`.
	CorePath = "/kp/api/v1"
	// ExtensionsPath the named groups are REST at `/kp/apis/{GROUP_NAME}/{Version}`.
	ExtensionsPath = "/kp/apis"
)

var (
	ErrInvalidAPI    = errors.New("invalid api")
	ErrAPIRegistered = errors.New("api registered already")
)

func combineBuilderServerHTTPService(ctx context.Context, svr *Server, serviceBuilders ...HandlerBuilder) (map[string]http.Handler, error) {

	userHandlers := make(map[string]http.Handler)
	registerMap := make(map[string]struct{})

	router := mux.NewRouter()

	for _, build := range serviceBuilders {
		handler, info, err := build(ctx, svr)
		if err != nil {
			return nil, err
		}
		if !info.IsCore && len(info.PathPrefix) == 0 && (len(info.Name) == 0 || len(info.Version) == 0) {
			return nil, ErrInvalidAPI
		}
		var pathPrefix string
		if len(info.PathPrefix) != 0 {
			pathPrefix = info.PathPrefix
		} else if info.IsCore {
			pathPrefix = CorePath
		} else {
			pathPrefix = path.Join(ExtensionsPath, info.Name, info.Version)
		}
		if _, ok := registerMap[pathPrefix]; ok {
			return nil, ErrAPIRegistered
		}

		xlog.Info(fmt.Sprintf("register REST path: %s", pathPrefix))
		registerMap[pathPrefix] = struct{}{}
		if len(info.PathPrefix) != 0 {
			// If PathPrefix is specified, register directly into userHandlers
			userHandlers[pathPrefix] = handler
		} else {
			// If PathPrefix is not specified, register into apiService,
			// and finally apiService is registered in userHandlers.
			router.PathPrefix(pathPrefix).Handler(handler)
			if info.IsCore {
				// TODO
			}
		}
	}
	userHandlers[pdAPIPrefix] = router

	return userHandlers, nil
}

func Create(ctx context.Context, cfg *config.Config) (s *Server, err error) {
	return nil, nil
}

func (s *Server) Run() error {
	return nil
}

func (s *Server) Close() {

}
