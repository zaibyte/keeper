package server

import (
	"context"
	"errors"
	"math"
	"time"

	"g.tesamc.com/IT/zproto/pkg/stmpb"
	"github.com/gogo/protobuf/proto"

	"g.tesamc.com/IT/keeper/pkg/meta"

	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/templexxx/tsc"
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

	zBufs, _, err := s.metaC.GetZBufs(ctx, request.GetState())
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

	s.metaLock.Lock()
	defer s.metaLock.Unlock()

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	zBuf := request.GetZbuf()

	states, err := s.metaC.PutZBuf(ctx, zBuf)
	if err != nil {
		return nil, err
	}

	for _, disk := range zBuf.GetDisks() {
		if disk.GetState() == metapb.DiskState_Disk_Broken {

			if s.mCache.isDiskOffline(disk.Id) {
				continue
			}

			oj, err2 := s.offline(context.Background(), &metapb.OfflinePrepareParams{
				Device: &metapb.DeviceScope{
					Name:       metapb.DeviceName_Device_Disk,
					DeviceId:   disk.GetId(),
					InstanceId: disk.GetInstanceId(),
				},
				Reason: metapb.OfflineReason_Offline_Broken,
			})
			if err2 != nil {
				continue
			}
			if oj != nil {
				s.mCache.addDiskOffline(disk.Id)
			}
		}
	}

	return &keeperpb.ZBufHeartbeatResponse{
		Header: s.header(),
		States: states,
	}, nil
}

func (s *Server) GetGroups(ctx context.Context, request *keeperpb.GetGroupsRequest) (*keeperpb.GetGroupResponse, error) {
	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	gps, err := s.metaC.GetGroups(ctx, request.GetState())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupResponse{
		Header: s.header(),
		Group:  gps,
	}, nil
}

func (s *Server) GetGroup(ctx context.Context, request *keeperpb.GetGroupRequest) (*keeperpb.GetGroupResponse, error) {

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	gp, err := s.metaC.GetGroup(ctx, request.GetId())
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetGroupResponse{
		Header: s.header(),
		Group:  []*metapb.Group{gp},
	}, nil
}

func (s *Server) ExtentHeartbeat(ctx context.Context, request *keeperpb.ExtentHeartbeatRequest) (*keeperpb.ExtentHeartbeatResponse, error) {

	s.metaLock.Lock()
	defer s.metaLock.Unlock()

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	exts, err := s.metaC.UpdateExtents(ctx, request.GetExtents())
	if err != nil {
		return nil, err
	}

	return &keeperpb.ExtentHeartbeatResponse{
		Header: s.header(),
		Extent: exts.Exts,
	}, nil
}

func (s *Server) ListUnhealthy(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListUnhealthyResponse, error) {
	err := s.validRequest(header)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	devs, err := s.metaC.ListUnhealthy(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ListUnhealthyResponse{
		Header:  s.header(),
		Devices: devs,
	}, nil
}

func (s *Server) ListOfflineJob(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListOfflineJobResponse, error) {
	err := s.validRequest(header)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	jobs, err := s.metaC.ListOfflineJob(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ListOfflineJobResponse{
		Header: s.header(),
		Jobs:   jobs,
	}, nil
}

func (s *Server) ListCollapse(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.ListCollapseResponse, error) {
	err := s.validRequest(header)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	collapse, err := s.metaC.ListCollapse(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.ListCollapseResponse{
		Header: s.header(),
		Ids:    collapse,
	}, nil
}

func (s *Server) RemoveCollapse(ctx context.Context, request *keeperpb.RemoveCollapseRequest) (*keeperpb.ResponseHeader, error) {

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	err = s.metaC.RemoveCollapse(ctx, request.GetId())
	if err != nil {
		return nil, err
	}
	return s.header(), nil
}

func (s *Server) Offline(ctx context.Context, request *keeperpb.OfflineRequest) (*keeperpb.OfflineResponse, error) {

	s.metaLock.Lock()
	defer s.metaLock.Unlock()

	err := s.validRequest(request.GetHeader())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	job, err := s.offline(ctx, request.GetParams())
	if err != nil {
		return nil, err
	}

	return &keeperpb.OfflineResponse{
		Header: s.header(),
		Job:    job,
	}, nil
}

func (s *Server) Dump(ctx context.Context, header *keeperpb.RequestHeader) (*keeperpb.DumpResponse, error) {
	err := s.validRequest(header)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	d, err := s.metaC.Dump(ctx)
	if err != nil {
		return nil, err
	}

	return &keeperpb.DumpResponse{
		Header: s.header(),
		Dump:   d,
	}, nil
}

func (s *Server) Clean(ctx context.Context, request *keeperpb.CleanRequest) (*keeperpb.ResponseHeader, error) {
	err := s.validRequest(request.Header)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, defaultGRPCTimeout)
	defer cancel()

	err = s.metaC.Clean(ctx, time.Duration(request.Expiration), tsc.UnixNano())
	if err != nil {
		return nil, err
	}

	return s.header(), nil
}

func (s *Server) DeleteObjs(_ctx context.Context, request *keeperpb.DeleteObjsRequest) (*keeperpb.ResponseHeader, error) {

	err := s.validRequest(request.Header)
	if err != nil {
		return nil, err
	}

	s.delQ.Push(request.Oids)

	return s.header(), nil
}

func (s *Server) GetPutPolicy(_ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetPutPolicyResponse, error) {

	err := s.validRequest(request)
	if err != nil {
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

func (s *Server) GetZBufParams(ctx context.Context, request *keeperpb.RequestHeader) (*keeperpb.GetZBufParamsResponse, error) {

	err := s.validRequest(request)
	if err != nil {
		return nil, err
	}

	return &keeperpb.GetZBufParamsResponse{
		Header: s.header(),
		Params: proto.Clone(s.cfg.ZBuf.Params).(*stmpb.ZBufParams),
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

const (
	maxRequestBytes   = 10 * 1024 * 1024
	grpcOverheadBytes = 512 * 1024
	maxSendBytes      = math.MaxInt32
)

// registerGRPC creates *grpc.Server and register keeper server to grpc.
func registerGRPC(s *Server, gopts ...grpc.ServerOption) *grpc.Server {
	var opts []grpc.ServerOption

	opts = append(opts, grpc.MaxRecvMsgSize(maxRequestBytes+grpcOverheadBytes))
	opts = append(opts, grpc.MaxSendMsgSize(maxSendBytes))
	// encoding.RegisterCompressor("lz4") we've already registered lz4 in main.go by import lz4 pkg anonymous.

	grpcServer := grpc.NewServer(append(opts, gopts...)...)

	keeperpb.RegisterKEEPERServer(grpcServer, s)

	// server should register all the services manually
	// see https://github.com/grpc/grpc/blob/master/doc/health-checking.md for more
	hsrv := health.NewServer()
	hsrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, hsrv)

	return grpcServer
}

func (s *Server) offline(ctx context.Context, params *metapb.OfflinePrepareParams) (*metapb.OfflineJob, error) {

	prepareRet, err := s.metaC.OfflinePrepare(ctx, params)
	if err != nil {
		if errors.Is(err, orpc.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if prepareRet.Job != nil {
		return prepareRet.Job, nil
	}

	execParams, err := meta.GenOfflineExecParams(params, prepareRet,
		uint64(s.cfg.ZBuf.MinDiskSpace), s.cfg.ZBuf.Replicas.IsolationLevels, int(s.cfg.ZBuf.Replicas.Replicas), s.extDiskSize)
	if err != nil {
		return nil, err
	}

	err = s.metaC.OfflineExec(ctx, execParams)

	// TODO if exec offline failed, should I retry?
	return nil, err
}
