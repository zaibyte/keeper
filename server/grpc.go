package server

import (
	"context"
	"fmt"
	"math"
	"time"

	"g.tesamc.com/IT/zaipkg/xmath/xrand"

	"g.tesamc.com/IT/keeper/pkg/diskpicker"
	"g.tesamc.com/IT/keeper/pkg/diskpicker/filter"
	"g.tesamc.com/IT/keeper/server/meta"
	"g.tesamc.com/IT/zaipkg/extutil"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/uid"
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

	go func() {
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
	}()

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
		return nil, err
	}
	if prepareRet.Job != nil {
		return prepareRet.Job, nil
	}

	zBufs := prepareRet.ZBufs

	now := tsc.UnixNano()

	// Actually we should jump over the offline device (which
	picker := diskpicker.New(zBufs, uint64(s.cfg.ZBuf.MinDiskSpace), s.cfg.ZBuf.Replicas.IsolationLevels)

	insID := params.Device.GetInstanceId()

	disksExts := prepareRet.DeviceExts[params.Device.GetInstanceId()]

	diskJob := make([]*metapb.OfflineDiskExecParams, 0, len(disksExts.Exts))

	for diskID, diskExts := range disksExts.Exts {

		changedExts := make([]*metapb.Extent, 0, len(disksExts.Exts)*int(s.cfg.ZBuf.Replicas.Replicas+1)) // replicas, clone_job dst.

		for _, ext := range diskExts.Set {

			state := metapb.ExtentState_Extent_Broken
			if params.Reason == metapb.OfflineReason_Offline_OP {
				state = metapb.ExtentState_Extent_Sealed
			}
			extutil.SetState(ext, state)
			changedExts = append(changedExts, ext)

			gid := uint32(uid.GetGroupID(ext.GetId()))
			g := prepareRet.Groups[gid]
			coDisks := make([]filter.DiskLocation, 0, 2)

			sealedExts := make([]uint32, 0, len(g.Exts))

			for _, ge := range g.Exts {

				coDisks = append(coDisks, filter.DiskLocation{
					DiskID:     ge.DiskId,
					InstanceID: ge.GetInstanceId(),
				})

				ge.LastUpdate = now

				if ge.Id != ext.Id {
					extutil.SetState(ge, metapb.ExtentState_Extent_Sealed)
				}

				if ge.GetState() == metapb.ExtentState_Extent_Sealed {
					sealedExts = append(sealedExts, ge.Id)
				}
			}

			pDisk := picker.PickOne(uint16(g.GetVersion()), g.GetPreferDisk(), coDisks)
			if pDisk == nil {
				err = xerrors.WithMessage(orpc.ErrBoxFull, "no avail disk for new extent")
				return nil, err
			}

			var seqID uint16 = 0
			for i := 1; i < uid.MaxGroupSeq; i++ {
				_, ok := g.Exts[uint32(i)]
				if !ok {
					seqID = uint16(i)
					break
				}
			}
			if seqID == 0 {
				err = xerrors.WithMessage(orpc.ErrBoxFull, fmt.Sprintf("no avail seq_id for group: %d", gid))

				return nil, orpc.ErrBoxFull
			}

			cloneDst := &metapb.Extent{
				Id:         uid.MakeExtID(uint16(gid), seqID),
				State:      metapb.ExtentState_Extent_Clone,
				DiskId:     pDisk.Id,
				InstanceId: pDisk.InstanceId,
				CloneJob: &metapb.CloneJob{
					IsSource: false,
					State:    metapb.CloneJobState_CloneJob_Init,
				},
				LastUpdate: now,
			}

			cloneSrc := g.Exts[sealedExts[xrand.Int63n(int64(len(sealedExts)))]]
			cloneSrc.CloneJob = &metapb.CloneJob{
				IsSource: true,
				State:    metapb.CloneJobState_CloneJob_Init,
			}

			changedExts = append(changedExts, cloneDst)
			changedExts = append(changedExts, cloneSrc)
		}

		diskJob = append(diskJob, &metapb.OfflineDiskExecParams{
			Job: &metapb.OfflineJob{
				State:    metapb.OfflineState_Offline_Init,
				SonTotal: uint64(len(diskExts.Set)),
				Params: &metapb.OfflinePrepareParams{
					Device: &metapb.DeviceScope{
						Name:       metapb.DeviceName_Device_Disk,
						DeviceId:   diskID,
						InstanceId: insID,
					},
					Reason: params.Reason,
				},
				LastUpdate: now,
			},
			Exts: changedExts,
		})
	}

	var zBufJob *metapb.OfflineJob = nil
	if params.Device.Name == metapb.DeviceName_Device_ZBuf {
		zBufJob = &metapb.OfflineJob{
			State:    metapb.OfflineState_Offline_Init,
			SonTotal: uint64(len(disksExts.Exts)),
			Params: &metapb.OfflinePrepareParams{
				Device: &metapb.DeviceScope{
					Name:       metapb.DeviceName_Device_ZBuf,
					DeviceId:   insID,
					InstanceId: insID,
				},
				Reason: params.Reason,
			},
			LastUpdate: now,
		}
	}

	err = s.metaC.OfflineExec(ctx, &metapb.OfflineExecParams{
		ZBuf_Job: zBufJob,
		DiskJob:  diskJob,
		Version:  prepareRet.Version,
	})

	// TODO if exec offline failed, should I retry?
	return nil, err
}
