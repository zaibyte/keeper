package server

import (
	"context"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"github.com/pkg/errors"

	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetZBuf gets ZBuf address by its ID.
// It'll be invoked when Client has no address info of a certain ZBuf,
// it's rare just in case bad things happen.
func (s *Server) GetZBuf(ctx context.Context, request *keeperpb.GetZBufRequest) (*keeperpb.GetZBufResponse, error) {

	if err := s.validateRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	rc := s.cluster
	if rc == nil {
		return &keeperpb.GetZBufResponse{Header: s.notBootstrappedHeader()}, nil
	}
	zbuf := rc.GetZBufByID(request.GetInstanceId())
	if zbuf == nil {
		return &keeperpb.GetZBufResponse{Header: s.header()}, nil
	}

	return &keeperpb.GetZBufResponse{
		Header: s.header(),
		Zbuf:   zbuf.Meta,
	}, nil
}

func (s *Server) GetAllZBufs(ctx context.Context, request *keeperpb.GetAllZBufsRequest) (*keeperpb.GetAllZBufsResponse, error) {

	if err := s.validateRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	rc := s.cluster
	if rc == nil {
		return &keeperpb.GetAllZBufsResponse{Header: s.notBootstrappedHeader()}, nil
	}
	zbufs, err := rc.GetAllZBufs()
	if err != nil {
		return nil, err
	}
	if zbufs == nil {
		return &keeperpb.GetAllZBufsResponse{Header: s.header()}, nil
	}

	return &keeperpb.GetAllZBufsResponse{
		Header: s.header(),
		Zbufs:  zbufs,
	}, nil
}

func (s *Server) ZBufHeartbeat(ctx context.Context, request *keeperpb.ZBufHeartbeatRequest) (*keeperpb.ZBufHeartbeatResponse, error) {

	if err := s.validateRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	rc := s.cluster

	if kperr := checkZBuf(rc, request.GetId()); kperr != nil {
		return &keeperpb.ZBufHeartbeatResponse{
			Header: s.errorHeader(kperr),
		}, nil
	}

	zid := request.GetId()
	zbf := rc.GetZBufByID(zid)
	if zbf == nil {
		return nil, errors.Errorf("store %v not found", zid)
	}

	err := rc.HandleZBufHeartbeat(request)
	if err != nil {
		return nil, status.Errorf(codes.Unknown, err.Error())
	}

	return &keeperpb.ZBufHeartbeatResponse{}, nil
}

func (s *Server) header() *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{ClusterId: s.cluster.ID}
}

// validateRequest checks if Server is running and clusterID is matched.
// TODO: Call it in gRPC interceptor.
func (s *Server) validateRequest(header *keeperpb.RequestHeader) error {
	if s.IsClosed() {
		return status.Errorf(codes.Unknown, "server not started")
	}
	if header.GetClusterId() != s.cluster.ID {
		return status.Errorf(codes.FailedPrecondition, "mismatch cluster id, need %d but got %d", s.cluster.ID, header.GetClusterId())
	}
	return nil
}

func (s *Server) errorHeader(err *keeperpb.Error) *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		ClusterId: s.cluster.ID,
		Error:     err,
	}
}

func (s *Server) notBootstrappedHeader() *keeperpb.ResponseHeader {
	return s.errorHeader(&keeperpb.Error{
		Type:    uint32(orpc.ErrNotBootstrapped),
		Message: "cluster is not bootstrapped",
	})
}

// TODO validateLeader

// checkZBuf returns an error response if the ZBuf instance exists and is in tombstone state.
// It returns nil if it can't get the ZBuf.
func checkZBuf(rc *cluster.RaftCluster, id uint32) *keeperpb.Error {
	zb := rc.GetZBufByID(id)
	if zb != nil {
		if zb.Meta.GetState() == metapb.ZBufState_ZBuf_Tombstone {
			return &keeperpb.Error{
				Type:    uint32(orpc.ErrInstanceTombstone),
				Message: "zbuf instance is tombstone",
			}
		}
	}
	return nil
}
