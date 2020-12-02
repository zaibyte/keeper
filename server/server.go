package server

import (
	"context"

	"g.tesamc.com/IT/keeper/server/config"
)

type Server struct {
}

func Create(ctx context.Context, cfg *config.Config) (s *Server, err error) {
	return nil, nil
}

func (s *Server) Run() error {
	return nil
}

func (s *Server) Close() {

}
