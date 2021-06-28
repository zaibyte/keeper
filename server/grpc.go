package server

import (
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/keeper/server/meta"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const defaultGRPCTimeout = 3 * time.Second

func (s *Server) GetMembers(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetMemberResponse, error) {

	err := s.validRequest(request)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	return s.metaC.GetKeepers(ctx)
}

func (s *Server) AddNode(ctx context.Context, request *keeperpb.AddNodeRequest) (*keeperpb.ResponseHeader, error) {

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	err = s.metaC.AddNode(ctx, request.GetNodeId(), request.GetAddr())
	if err != nil {
		return s.errorHeader(&keeperpb.Error{
			Code: uint32(orpc.ErrInternalServer),
			Msg:  err.Error(),
		}), err
	}

	return s.header(), nil

}

func (s *Server) RemoveNode(ctx context.Context, request *keeperpb.RemoveNodeRequest) (*keeperpb.ResponseHeader, error) {
	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	err = s.metaC.RemoveNode(ctx, request.GetNodeId())
	if err != nil {
		return s.errorHeader(&keeperpb.Error{
			Code: uint32(orpc.ErrInternalServer),
			Msg:  err.Error(),
		}), err
	}

	return s.header(), nil
}

func (s *Server) GetZBufs(ctx context.Context, request *keeperpb.GetZBufsRequest) (*keeperpb.GetZBufResponse, error) {
	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	zBufs, err := s.metaC.GetZBufs(ctx, request.GetState())
	if err != nil {
		return &keeperpb.GetZBufResponse{
			Header: s.errorHeader(&keeperpb.Error{
				Code: uint32(orpc.ErrToErrno(err)),
				Msg:  err.Error(),
			}),
			Zbuf: nil,
		}, err
	}

	return &keeperpb.GetZBufResponse{
		Header: s.header(),
		Zbuf:   zBufs,
	}, err
}

func (s *Server) GetZBuf(ctx context.Context, request *keeperpb.GetZBufRequest) (*keeperpb.GetZBufResponse, error) {
	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	zbuf, err := s.metaC.GetZBuf(ctx, request.GetId())
	if err != nil {
		return &keeperpb.GetZBufResponse{
			Header: s.errorHeader(&keeperpb.Error{
				Code: uint32(orpc.ErrToErrno(err)),
				Msg:  err.Error(),
			}),
			Zbuf: nil,
		}, err
	}

	return &keeperpb.GetZBufResponse{
		Header: s.header(),
		Zbuf:   []*metapb.ZBuf{zbuf},
	}, err
}

func (s *Server) ZBufHeartbeat(ctx context.Context, request *keeperpb.ZBufHeartbeatRequest) (*keeperpb.ZBufHeartbeatResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	if err := checkZBuf(ctx, s.metaC, request.GetId()); err != nil {
		if !errors.Is(err, orpc.ErrNotFound) {
			return nil, err
		}
	}

	err := s.metaC.HandleZBufHeartbeat(request)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ZBufHeartbeatResponse{}, nil
}

func (s *Server) GetGroups(ctx context.Context, request *keeperpb.GetGroupsRequest) (*keeperpb.GetGroupResponse, error) {
	panic("implement me")
}

func (s *Server) ListOffline(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListOfflineResponse, error) {
	panic("implement me")
}

func (s *Server) ListOfflineJob(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListOfflineJobResponse, error) {
	panic("implement me")
}

func (s *Server) ListCollapse(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListCollapseResponse, error) {
	panic("implement me")
}

func (s *Server) RemoveCollapse(ctx context.Context, request *keeperpb.RemoveCollapseRequest) (*keeperpb.ResponseHeader, error) {
	panic("implement me")
}

func (s *Server) Offline(ctx context.Context, request *keeperpb.OfflineRequest) (*keeperpb.OfflineResponse, error) {
	panic("implement me")
}

func (s *Server) Dump(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.DumpResponse, error) {
	panic("implement me")
}

func (s *Server) Clean(ctx context.Context, request *keeperpb.CleanRequest) (*keeperpb.ResponseHeader, error) {
	panic("implement me")
}

func (s *Server) RemoveZBuf(ctx context.Context, request *keeperpb.ZbufRequest) (*keeperpb.ResponseHeader, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	err := s.metaC.RemoveZBuf(ctx, request.GetInstanceId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.metaC.GetClusterID(),
	}, nil
}

func (s *Server) AllocateDiskID(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.AllocateDiskIDResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(header); err != nil {
		return nil, err
	}

	id, err := s.metaC.AllocateDiskID(ctx)
	if err != nil {
		return nil, err
	}
	return &keeperpb.AllocateDiskIDResponse{Header: s.header(), DiskId: id}, nil
}

func (s *Server) RemoveDisk(ctx context.Context, request *keeperpb.DiskRequest) (*keeperpb.ResponseHeader, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	err := s.metaC.Remove(ctx, request.GetInstanceId(), request.GetDiskId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.metaC.GetClusterID(),
	}, nil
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
	ctx := s.metaC

	var lastBind time.Time
	for {
		request, err := Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if s.IsClosed() {
			return orpc.ErrServiceClosed
		}

		if err = s.validRequest(request.GetHeader()); err != nil {
			return err
		}

		zid := request.GetInstanceId()
		if time.Since(lastBind) > s.cfg.HeartbeatStreamBindInterval.Duration {
			s.hbStreams.BindStream(zid, server)
			lastBind = time.Now()
		}

		err = ctx.HandleExtentHeartbeat(request)
		if err != nil {
			msg := err.Error()
			s.hbStreams.SendErr(uint32(orpc.ErrInternalServer), msg)
			continue
		}
	}
}

func (s *Server) GetGroup(ctx context.Context, request *keeperpb.GetGroupRequest) (*keeperpb.GetGroupResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	group, err := s.metaC.GetGroup(ctx, request.GetId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupResponse{
		Header: s.header(),
		Group:  group,
	}, nil
}

func (s *Server) GetAllGroups(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetGroupsResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request); err != nil {
		return nil, err
	}

	groups, err := s.metaC.GetAllGroups(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupsResponse{
		Header: s.header(),
		Groups: groups,
	}, nil
}

func (s *Server) GetWritableGroups(ctx context.Context, request *keeperpb.GetWritableGroupRequest) (*keeperpb.GetWritableGroupResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	groups, err := s.metaC.GetWritableGroups(ctx, request.GetCnt())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetWritableGroupResponse{
		Header: s.header(),
		Groups: groups,
	}, nil
}

func (s *Server) DeleteObjs(_ctx context.Context, request *keeperpb.DeleteObjsRequest) (*keeperpb.ResponseHeader, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request.GetHeader()); err != nil {
		return nil, err
	}

	s.delQ.Push(request.Oids)

	return s.header(), nil
}

func (s *Server) GetPutPolicy(_ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetPutPolicyResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validRequest(request); err != nil {
		return nil, err
	}

	pcnt := len(s.cfg.ZBuf.PutPolicies)
	if pcnt == 0 {
		return nil, xerrors.WithMessage(orpc.ErrNotFound, "there is no avail put policy")
	}

	ps := make([]*keeperpb.PutPolicy, pcnt)
	for i, p := range s.cfg.ZBuf.PutPolicies {
		ps[i] = &keeperpb.PutPolicy{
			Min:        p.Min,
			Max:        p.Max,
			Version:    p.Version,
			PreferDisk: metapb.DiskType(p.PreferDiskCode),
		}
	}

	return &keeperpb.GetPutPolicyResponse{
		Header:   s.header(),
		Policies: ps,
	}, nil
}

func (s *Server) header() *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.metaC.GetClusterID(),
	}
}

// validRequest checks if Server is running and boxID is matched.
// TODO: Call it in gRPC interceptor.
func (s *Server) validRequest(header *keeperpb.RequestHeader) error {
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
		BoxId: s.metaC.GetBoxID(),
		Error: err,
	}
}

func (s *Server) notBootstrappedHeader() *keeperpb.ResponseHeader {
	return s.errorHeader(&keeperpb.Error{
		Code: uint32(orpc.ErrNotBootstrapped),
		Msg:  "cluster is not bootstrapped",
	})
}

// checkZBuf returns an error response if the ZBuf instance exists and is in tombstone state.
// It returns nil if it can't get the ZBuf.
func checkZBuf(ctx context.Context, rc meta.Client, id uint32) error {
	zb, err := rc.GetZBuf(ctx, id)
	if err != nil {
		return err
	}
	if zb != nil {
		if zb.GetState() == metapb.ZBufState_ZBuf_Tombstone {
			return orpc.ErrInstanceTombstone
		}
	}
	return nil
}

const (
	maxRequestBytes   = 10 * 1024 * 1024
	grpcOverheadBytes = 512 * 1024
	maxStreams        = math.MaxUint32
	maxSendBytes      = math.MaxInt32
)

// registerGRPC creates *grpc.Server and register keeper server to grpc.
func registerGRPC(s *Server, gopts ...grpc.ServerOption) *grpc.Server {
	var opts []grpc.ServerOption

	opts = append(opts, grpc.MaxRecvMsgSize(maxRequestBytes+grpcOverheadBytes))
	opts = append(opts, grpc.MaxSendMsgSize(maxSendBytes))
	opts = append(opts, grpc.MaxConcurrentStreams(maxStreams))

	grpcServer := grpc.NewServer(append(opts, gopts...)...)

	keeperpb.RegisterKEEPERServer(grpcServer, s)

	// server should register all the services manually
	// see https://github.com/grpc/grpc/blob/master/doc/health-checking.md for more
	hsrv := health.NewServer()
	hsrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, hsrv)

	return grpcServer
}
