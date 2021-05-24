package xhandle

import (
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/keeper/server"
	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func (s *server.Server) GetInfo(_ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.ResponseHeader, error) {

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

func (s *server.Server) GetLeader(_ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetLeaderResponse, error) {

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

func (s *server.Server) GetMembers(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetMemberResponse, error) {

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

func (s *server.Server) GetZBuf(ctx context.Context, request *keeperpb.ZbufRequest) (*keeperpb.GetZBufResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	zbuf, err := s.cluster.GetZBuf(ctx, request.GetInstanceId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetZBufResponse{
		Header: s.header(),
		Zbuf:   zbuf,
	}, nil
}

func (s *server.Server) GetAllZBufs(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetAllZbufResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request); err != nil {
		return nil, err
	}

	zbufs, err := s.cluster.GetAllZBufs(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetAllZbufResponse{
		Header: s.header(),
		Zbufs:  zbufs,
	}, nil
}

func (s *server.Server) ZBufHeartbeat(ctx context.Context, request *keeperpb.ZBufHeartbeatRequest) (*keeperpb.ZBufHeartbeatResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	if err := checkZBuf(ctx, s.cluster, request.GetId()); err != nil {
		if !errors.Is(err, orpc.ErrNotFound) {
			return nil, err
		}
	}

	err := s.cluster.HandleZBufHeartbeat(request)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ZBufHeartbeatResponse{}, nil
}

func (s *server.Server) RemoveZBuf(ctx context.Context, request *keeperpb.ZbufRequest) (*keeperpb.ResponseHeader, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	err := s.cluster.RemoveZBuf(ctx, request.GetInstanceId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.cluster.GetClusterID(),
	}, nil
}

func (s *server.Server) AllocateDiskID(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.AllocateDiskIDResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(header); err != nil {
		return nil, err
	}

	id, err := s.cluster.AllocateDiskID(ctx)
	if err != nil {
		return nil, err
	}
	return &keeperpb.AllocateDiskIDResponse{Header: s.header(), DiskId: id}, nil
}

func (s *server.Server) RemoveDisk(ctx context.Context, request *keeperpb.DiskRequest) (*keeperpb.ResponseHeader, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	err := s.cluster.RemoveDisk(ctx, request.GetInstanceId(), request.GetDiskId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.cluster.GetClusterID(),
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

func (s *server.Server) ExtentHeartbeat(stream keeperpb.KEEPER_ExtentHeartbeatServer) error {

	server := &heartbeatServer{stream: stream}
	c := s.cluster

	var lastBind time.Time
	for {
		request, err := server.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if s.IsClosed() {
			return orpc.ErrServiceClosed
		}

		if err = s.validReqWithClusterID(request.GetHeader()); err != nil {
			return err
		}

		zid := request.GetInstanceId()
		if time.Since(lastBind) > s.cfg.HeartbeatStreamBindInterval.Duration {
			s.hbStreams.BindStream(zid, server)
			lastBind = time.Now()
		}

		err = c.HandleExtentHeartbeat(request)
		if err != nil {
			msg := err.Error()
			s.hbStreams.SendErr(uint32(orpc.ErrInternalServer), msg)
			continue
		}
	}
}

func (s *server.Server) GetGroup(ctx context.Context, request *keeperpb.GetGroupRequest) (*keeperpb.GetGroupResponse, error) {

	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	group, err := s.cluster.GetGroup(ctx, request.GetId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupResponse{
		Header: s.header(),
		Group:  group,
	}, nil
}

func (s *server.Server) GetAllGroups(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetGroupsResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request); err != nil {
		return nil, err
	}

	groups, err := s.cluster.GetAllGroups(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupsResponse{
		Header: s.header(),
		Groups: groups,
	}, nil
}

func (s *server.Server) GetWritableGroups(ctx context.Context, request *keeperpb.GetWritableGroupRequest) (*keeperpb.GetWritableGroupResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	groups, err := s.cluster.GetWritableGroups(ctx, request.GetCnt())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetWritableGroupResponse{
		Header: s.header(),
		Groups: groups,
	}, nil
}

func (s *server.Server) DeleteObjs(_ctx context.Context, request *keeperpb.DeleteObjsRequest) (*keeperpb.ResponseHeader, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request.GetHeader()); err != nil {
		return nil, err
	}

	s.delQ.Push(request.Oids)

	return s.header(), nil
}

func (s *server.Server) GetPutPolicy(_ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetPutPolicyResponse, error) {
	if s.IsClosed() {
		return nil, orpc.ErrServiceClosed
	}

	if err := s.validReqWithClusterID(request); err != nil {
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

func (s *server.Server) header() *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		BoxId:     uint64(s.cfg.App.BoxID),
		ClusterId: s.cluster.GetClusterID(),
	}
}

// validReqWithClusterID checks if Server is running and boxID & clusterID are matched.
// TODO: Call it in gRPC interceptor.
func (s *server.Server) validReqWithClusterID(header *keeperpb.RequestHeader) error {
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
func (s *server.Server) validateRequest(header *keeperpb.RequestHeader) error {
	if s.IsClosed() {
		return status.Errorf(codes.Unknown, "server not started")
	}
	if header.GetBoxId() != uint64(s.cfg.App.BoxID) {
		return status.Errorf(codes.FailedPrecondition, "mismatch box id, need %d but got %d", s.cfg.App.BoxID, header.GetBoxId())
	}

	return nil
}

func (s *server.Server) errorHeader(err *keeperpb.Error) *keeperpb.ResponseHeader {
	return &keeperpb.ResponseHeader{
		ClusterId: s.cluster.GetClusterID(),
		Error:     err,
	}
}

func (s *server.Server) notBootstrappedHeader() *keeperpb.ResponseHeader {
	return s.errorHeader(&keeperpb.Error{
		Code: uint32(orpc.ErrNotBootstrapped),
		Msg:  "cluster is not bootstrapped",
	})
}

// checkZBuf returns an error response if the ZBuf instance exists and is in tombstone state.
// It returns nil if it can't get the ZBuf.
func checkZBuf(ctx context.Context, rc cluster.Cluster, id uint32) error {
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
func registerGRPC(s *server.Server, gopts ...grpc.ServerOption) *grpc.Server {
	var opts []grpc.ServerOption

	opts = append(opts, grpc.MaxRecvMsgSize(maxRequestBytes+grpcOverheadBytes))
	opts = append(opts, grpc.MaxSendMsgSize(maxSendBytes))
	opts = append(opts, grpc.MaxConcurrentStreams(maxStreams))
	grpcServer := grpc.NewServer(append(opts, gopts...)...)

	keeperpb.RegisterKEEPERServer(grpcServer, s)

	// server should register all the services manually
	// use empty service name for all etcd services' health status,
	// see https://github.com/grpc/grpc/blob/master/doc/health-checking.md for more
	hsrv := health.NewServer()
	hsrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, hsrv)

	return grpcServer
}
