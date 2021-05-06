package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) GetInfo(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.ResponseHeader, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	// We won't do cluster id check here, because the Client may don't have cluster id in this time.
	err := s.validateRequest(request)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.cluster.GetClusterID(),
	}, nil
}

func (s *Server) GetLeader(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetLeaderResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	err := s.validReqWithClusterID(request)
	if err != nil {
		return nil, err
	}

	id, avail, err := s.cluster.GetLeaderID()
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetLeaderResponse{
		Header: s.header(),
		Id:     id,
		Avail:  avail,
	}, nil
}

func (s *Server) GetMember(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetMemberResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	err := s.validReqWithClusterID(request)
	if err != nil {
		return nil, err
	}

	m, err := s.cluster.GetMember(ctx)
	if err != nil {
		return nil, err
	}

	id, avail, err := s.cluster.GetLeaderID()
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetMemberResponse{
		Header:      s.header(),
		Members:     m,
		Leader:      id,
		LeaderAvail: avail,
	}, nil
}

// GetZBuf gets ZBuf address by its ID.
// It'll be invoked when Client has no address info of a certain ZBuf,
// it's rare just in case bad things happen.
func (s *Server) GetZBuf(ctx context.Context, request *keeperpb.GetZBufRequest) (*keeperpb.GetZBufResponse, error) {

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	c := s.cluster
	if c == nil {
		return &keeperpb.GetZBufResponse{Header: s.notBootstrappedHeader()}, nil
	}
	zbuf, err := c.GetZBuf(request.GetInstanceId())
	if err != nil {
		return &keeperpb.GetZBufResponse{Header: s.header()}, err
	}

	return &keeperpb.GetZBufResponse{
		Header: s.header(),
		Zbuf:   zbuf,
	}, nil
}

func (s *Server) GetAllZBufs(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetAllZbufResponse, error) {

	if err := s.validReqWithClusterID(request); err != nil {
		return nil, err
	}

	c := s.cluster
	if c == nil {
		return &keeperpb.GetAllZbufResponse{Header: s.notBootstrappedHeader()}, nil
	}
	zbufs, err := c.GetAllZBufs()
	if err != nil {
		return &keeperpb.GetAllZbufResponse{Header: s.header()}, err
	}

	return &keeperpb.GetAllZbufResponse{
		Header: s.header(),
		Zbufs:  zbufs,
	}, nil
}

func (s *Server) ZBufHeartbeat(ctx context.Context, request *keeperpb.ZBufHeartbeatRequest) (*keeperpb.ZBufHeartbeatResponse, error) {

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	c := s.cluster
	if c == nil {
		return &keeperpb.ZBufHeartbeatResponse{Header: s.notBootstrappedHeader()}, nil
	}

	if kperr := checkZBuf(c, request.GetId()); kperr != nil {
		return &keeperpb.ZBufHeartbeatResponse{
			Header: s.errorHeader(kperr),
		}, nil
	}

	zid := request.GetId()
	zbf := c.GetZBuf(zid)

	if zbf == nil {
		return nil, errors.New(fmt.Sprintf("store %d not found", zid))
	}

	err := c.HandleZBufHeartbeat(request)
	if err != nil {
		return nil, status.Errorf(codes.Unknown, err.Error())
	}

	return &keeperpb.ZBufHeartbeatResponse{}, nil
}

// heartbeatServer wraps KEEPER_ExtentHeartbeatServer to ensure when any error
// occurs on Send() or Recv(), both endpoints will be closed.
type heartbeatServer struct {
	stream keeperpb.KEEPER_ExtentHeartbeatServer
	closed int32
}

func (s *heartbeatServer) Recv() (*keeperpb.ExtentHeartbeatRequest, error) {
	if atomic.LoadInt32(&s.closed) == 1 {
		return nil, io.EOF
	}
	req, err := s.stream.Recv()
	if err != nil {
		atomic.StoreInt32(&s.closed, 1)
		return nil, err
	}
	return req, nil
}

const heartbeatSendTimeout = 5 * time.Second

var errSendHeartbeatTimeout = errors.New("send extent heartbeat timeout")

func (s *heartbeatServer) Send(m *keeperpb.ExtentHeartbeatResponse) error {
	if atomic.LoadInt32(&s.closed) == 1 {
		return io.EOF
	}
	done := make(chan error, 1)
	go func() { done <- s.stream.Send(m) }()
	select {
	case err := <-done:
		if err != nil {
			atomic.StoreInt32(&s.closed, 1)
		}
		return err
	case <-time.After(heartbeatSendTimeout):
		atomic.StoreInt32(&s.closed, 1)
		return errSendHeartbeatTimeout
	}
}

func (s *Server) ExtentHeartbeat(stream keeperpb.KEEPER_ExtentHeartbeatServer) error {

	server := &heartbeatServer{stream: stream}
	rc := s.cluster
	if rc == nil {
		resp := &keeperpb.ExtentHeartbeatResponse{
			Header: s.notBootstrappedHeader(),
		}
		return server.Send(resp)
	}

	var lastBind time.Time
	for {
		request, err := server.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if err = s.validReqWithClusterID(request.GetHeader()); err != nil {
			return err
		}

		zid := request.GetInstanceId()
		if time.Since(lastBind) > s.cfg.HeartbeatStreamBindInterval.Duration {
			s.hbStreams.BindStream(zid, server)
			lastBind = time.Now()
		}

		err = rc.HandleExtentHeartbeat(request)
		if err != nil {
			msg := err.Error()
			s.hbStreams.SendErr(uint32(orpc.ErrInternalServer), msg)
			continue
		}
	}
}

func (s *Server) GetGroup(ctx context.Context, request *keeperpb.GetGroupRequest) (*keeperpb.GetGroupResponse, error) {
	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	rc := s.cluster
	if rc == nil {
		return &keeperpb.GetGroupResponse{Header: s.notBootstrappedHeader()}, nil
	}
	group := rc.GetGroup(request.GetId())
	if group == nil {
		return &keeperpb.GetGroupResponse{Header: s.header()}, nil
	}

	return &keeperpb.GetGroupResponse{
		Header: s.header(),
		Group:  group,
	}, nil
}

func (s *Server) GetGroups(ctx context.Context, request *keeperpb.GetAllGroupsRequest) (*keeperpb.GetAllGroupsResponse, error) {
	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	rc := s.cluster
	if rc == nil {
		return &keeperpb.GetAllGroupsResponse{Header: s.notBootstrappedHeader()}, nil
	}

	groups := rc.GetAllGroups()
	if groups == nil {
		return &keeperpb.GetAllGroupsResponse{Header: s.header()}, nil
	}

	return &keeperpb.GetAllGroupsResponse{
		Header: s.header(),
		Groups: groups,
	}, nil
}

func (s *Server) header() *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.cluster.GetClusterID(),
	}
}

// validReqWithClusterID checks if Server is running and boxID & clusterID are matched.
// TODO: Call it in gRPC interceptor.
func (s *Server) validReqWithClusterID(header *keeperpb.RequestHeader) error {
	err := s.validateRequest(header)
	if err != nil {
		return err
	}
	if header.GetClusterId() != s.cluster.GetClusterID() {
		return status.Errorf(codes.FailedPrecondition, "mismatch cluster id, need %d but got %d", s.cluster.GetClusterID(), header.GetClusterId())
	}
	return nil
}

// validReqWithClusterID checks if Server is running and boxID is matched.
// Sometimes Client doesn't have the cluster id.
// TODO: Call it in gRPC interceptor.
func (s *Server) validateRequest(header *keeperpb.RequestHeader) error {
	if s.IsClosed() {
		return status.Errorf(codes.Unknown, "server not started")
	}
	if header.GetBoxId() != uint64(s.cfg.App.BoxID) {
		return status.Errorf(codes.FailedPrecondition, "mismatch box id, need %d but got %d", s.cfg.App.BoxID, header.GetBoxId())
	}

	return nil
}

func (s *Server) errorHeader(err *keeperpb.Error) *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		ClusterId: s.cluster.GetClusterID(),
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
func checkZBuf(rc cluster.Cluster, id uint32) *keeperpb.Error {
	zb := rc.GetZBuf(id)
	if zb != nil {
		if zb.GetState() == metapb.ZBufState_ZBuf_Tombstone {
			return &keeperpb.Error{
				Type:    uint32(orpc.ErrInstanceTombstone),
				Message: "zbuf instance is tombstone",
			}
		}
	}
	return nil
}
