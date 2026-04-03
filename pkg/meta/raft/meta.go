package raft

import (
	"context"
	"time"

	"github.com/zaibyte/keeper/pkg/meta"
	"github.com/zaibyte/zaipkg/orpc"
	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zaipkg/xdigest"
	"github.com/zaibyte/zaipkg/xerrors"
	"github.com/zaibyte/zaipkg/xraft"
	"github.com/zaibyte/zproto/pkg/keeperpb"
	"github.com/zaibyte/zproto/pkg/metapb"
	"github.com/zaibyte/zproto/pkg/stmpb"

	"github.com/lni/dragonboat/v3"
	rconfig "github.com/lni/dragonboat/v3/config"
	"github.com/templexxx/tsc"
	"google.golang.org/protobuf/proto"
)

// Meta implements meta.Client.
type Meta struct {
	BoxID     uint64
	ClusterID uint64
	NodeID    uint64

	cfg *xraft.Config
	rc  rconfig.Config
	nh  *dragonboat.NodeHost
}

var _ meta.Client = new(Meta) // Meta should implement meat.Client

// New creates a meta.Client instance which relies on a raft cluster.
func New(boxID uint64, instanceID string, cfg *xraft.Config) (meta.Client, error) {

	setLogger() // Using zaipkg/xlog.

	// Keeper will only run in the same IDC, the machine number is enough.
	nodeID := uid.GetMachineNumFromInstanceID(instanceID)

	// raft config.
	rc := rconfig.Config{
		NodeID:                 nodeID,
		ClusterID:              boxID, // Using boxID as clusterID.
		CheckQuorum:            cfg.RaftNode.CheckQuorum,
		ElectionRTT:            cfg.RaftNode.ElectionRTT,
		HeartbeatRTT:           cfg.RaftNode.HeartbeatRTT,
		SnapshotEntries:        cfg.RaftNode.SnapshotEntries,
		CompactionOverhead:     cfg.RaftNode.CompactionOverhead,
		MaxInMemLogSize:        cfg.RaftNode.MaxInMemLogSize,
		DisableAutoCompactions: cfg.RaftNode.DisableAutoCompactions,
	}

	// nodehost config
	nhc := rconfig.NodeHostConfig{
		WALDir:         cfg.NodeHost.WALDir,
		NodeHostDir:    cfg.NodeHost.NodeHostDir,
		RTTMillisecond: cfg.NodeHost.RTTMillisecond,
		RaftAddress:    cfg.NodeHost.RaftAddress,
	}
	// create a NodeHost instance. it is a facade interface allowing access to
	// all functionalities provided by dragonboat.
	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		return nil, err
	}

	return &Meta{
		BoxID:     boxID,
		ClusterID: boxID,
		NodeID:    nodeID,
		cfg:       cfg,
		rc:        rc,
		nh:        nh,
	}, nil
}

func (c *Meta) Start() error {

	initialMembers := c.cfg.Member.InitialMembers
	nh := c.nh
	if err := nh.StartCluster(initialMembers, c.cfg.Member.Join, NewISTM, c.rc); err != nil {
		return err
	}

	return nil
}

func (c *Meta) Stop() {
	c.nh.Stop()
}

// ---- Implements meta.Member ----//

func (c *Meta) GetClusterID() uint64 {
	return c.ClusterID
}

func (c *Meta) GetLeaderID() (uint64, bool, error) {

	return c.nh.GetLeaderID(c.ClusterID)
}

func (c *Meta) GetNodeID() uint64 {
	return c.NodeID
}

func (c *Meta) GetKeepers(ctx context.Context) (*keeperpb.GetMemberResponse, error) {

	sm, _ := makeStatement(MethodKeeperGet, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	kpMem := v.(map[uint64]string)

	m, err := c.nh.SyncGetClusterMembership(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}
	if len(m.Removed) != 0 {
		for id := range m.Removed { // Avoiding inconsistency between keepers & raft cluster members.
			delete(kpMem, id)
		}
	}

	leader, leaderAvail, _ := c.GetLeaderID()

	return &keeperpb.GetMemberResponse{
		Members:     kpMem,
		Leader:      leader,
		LeaderAvail: leaderAvail,
	}, nil
}

func (c *Meta) AddKeeper(ctx context.Context, nodeID uint64, addr string) error {

	cmd, err := makeCmd(MethodKeeperAdd, &uintm{nodeID}, &stringm{addr}, 0)
	if err != nil {
		return err
	}

	_, err = c.syncUpdate(ctx, cmd)
	return err
}

func (c *Meta) AddNode(ctx context.Context, nodeID uint64, addr string) error {

	return c.nh.SyncRequestAddNode(ctx, c.ClusterID, nodeID, addr, 0)
}

func (c *Meta) RemoveNode(ctx context.Context, nodeID uint64) error {

	// Remove raft cluster node first, because in get keepers process
	// stm will check raft cluster node and won't return removed raft node.
	// Which means even the next propose failed(removing keeper member),
	// keeper node will still being removed.
	err := c.nh.SyncRequestDeleteNode(ctx, c.ClusterID, nodeID, 0)
	if err != nil {
		return err
	}

	cmd, err := makeCmd(MethodKeeperRemove, &uintm{nodeID}, nil, 0)
	if err != nil {
		return err
	}

	_, err = c.syncUpdate(ctx, cmd)

	return err
}

type getZBufsRet struct {
	zBufs   []*metapb.ZBuf
	version uint64
}

// ---- Implements meta.ZBufer ----//

func (c *Meta) GetZBufs(ctx context.Context, state metapb.ZBufState) (zBufs []*metapb.ZBuf, version uint64, err error) {

	sm, _ := makeStatement(MethodZBufsGet, &uintm{v: uint64(state)}, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, 0, err
	}

	ret := v.(getZBufsRet)

	return ret.zBufs, ret.version, nil
}

func (c *Meta) GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error) {

	sm, _ := makeStatement(MethodZBufGet, &stringm{id}, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.(*metapb.ZBuf), nil
}

func (c *Meta) PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error) {

	cmd, err := makeCmd(MethodZBufPut, nil, zBuf, 0)
	if err != nil {
		return nil, err
	}

	data, err := c.syncUpdate(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp := new(keeperpb.ZBufStateResponse)
	err = proto.Unmarshal(data, resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *Meta) PutZBufParams(ctx context.Context, params *stmpb.ZBufParams) (*stmpb.ZBufParams, error) {

	cmd, err := makeCmd(MethodZBufParamsPut, nil, params, 0)
	if err != nil {
		return nil, err
	}

	d, err := c.syncUpdate(ctx, cmd)
	if err != nil {
		return nil, err
	}

	ret := new(stmpb.ZBufParams)
	err = proto.Unmarshal(d, ret)
	if err != nil {
		return nil, err
	}

	return ret, nil
}

// ---- Implements meta.Grouper ----//

func (c *Meta) GetGroups(ctx context.Context, state metapb.GroupState) ([]*metapb.Group, error) {

	sm, _ := makeStatement(MethodGroupsGet, &uintm{v: uint64(state)}, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.([]*metapb.Group), nil
}

func (c *Meta) GetGroup(ctx context.Context, id uint32) (*metapb.Group, error) {

	sm, _ := makeStatement(MethodGroupGet, &uintm{v: uint64(id)}, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.(*metapb.Group), nil
}

func (c *Meta) PrepareAddGroups(ctx context.Context) (meta.PrepareAddGroupsRet, error) {

	sm, _ := makeStatement(MethodGroupsAddPrepare, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return meta.PrepareAddGroupsRet{}, err
	}

	return v.(meta.PrepareAddGroupsRet), nil
}

func (c *Meta) AddGroups(ctx context.Context, groups []*metapb.Group, version uint64) error {

	cmd, err := makeCmd(MethodGroupsAdd, nil, &metapb.Groups{Groups: groups}, version)
	if err != nil {
		return err
	}

	_, err = c.syncUpdate(ctx, cmd)
	return err
}

func (c *Meta) UpdateExtents(ctx context.Context, exts []*metapb.Extent) (*metapb.Extents, error) {

	cmd, err := makeCmd(MethodExtentsUpdate, nil, &metapb.Extents{Exts: exts}, 0)
	if err != nil {
		return nil, err
	}

	data, err := c.syncUpdate(ctx, cmd)
	if err != nil {
		return nil, err
	}

	afterUpdate := new(metapb.Extents)
	_ = proto.Unmarshal(data, afterUpdate)

	return afterUpdate, nil
}

// ---- Implements meta.Lifecycler ----//

func (c *Meta) ListUnhealthy(ctx context.Context) ([]*metapb.UnhealthyDevice, error) {

	sm, _ := makeStatement(MethodUnhealthyList, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.([]*metapb.UnhealthyDevice), nil
}

func (c *Meta) ListOfflineJob(ctx context.Context) ([]*metapb.OfflineJob, error) {

	sm, _ := makeStatement(MethodOfflineJobList, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.([]*metapb.OfflineJob), nil
}

func (c *Meta) ListCollapse(ctx context.Context) ([]uint32, error) {

	sm, _ := makeStatement(MethodCollapseList, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.([]uint32), nil
}

func (c *Meta) RemoveCollapse(ctx context.Context, id uint32) error {

	cmd, err := makeCmd(MethodCollapseRemove, &uintm{uint64(id)}, nil, 0)
	if err != nil {
		return err
	}

	_, err = c.syncUpdate(ctx, cmd)
	return err
}

func (c *Meta) OfflinePrepare(ctx context.Context, params *metapb.OfflinePrepareParams) (
	ret *meta.OfflinePrepareRet, err error) {

	sm, err := makeStatement(MethodOfflinePrepare, nil, params, 0)
	if err != nil {
		return nil, err
	}

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	return v.(*meta.OfflinePrepareRet), nil
}

func (c *Meta) OfflineExec(ctx context.Context, params *metapb.OfflineExecParams) (err error) {

	cmd, err := makeCmd(MethodOfflineExec, nil, params, params.Version)
	if err != nil {
		return err
	}

	_, err = c.syncUpdate(ctx, cmd)
	return err
}

func (c *Meta) Dump(ctx context.Context) (*stmpb.Dump, error) {

	sm, _ := makeStatement(MethodStmDump, nil, nil, 0)

	v, err := c.syncRead(ctx, sm)
	if err != nil {
		return nil, err
	}

	p := v.([]byte)

	return &stmpb.Dump{
		StmVersion:  1,
		StmChecksum: xdigest.Sum64(p),
		CreatedTs:   uint64(tsc.UnixNano()),
		Stm:         p,
	}, nil
}

func (c *Meta) Clean(ctx context.Context, expiration time.Duration, now int64) error {

	cmd, err := makeCmd(MethodClean, &uintm{uint64(expiration)}, &uintm{uint64(now)}, 0)

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

const defaultTimeout = 3 * time.Second

func (c *Meta) syncRead(ctx context.Context, sm *stmpb.Statement) (v interface{}, err error) {

	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()

	v, err = c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v, nil
}

func (c *Meta) syncUpdate(ctx context.Context, cmd []byte) (data []byte, err error) {

	ctx, cancel := context.WithTimeout(ctx, defaultTimeout)
	defer cancel()

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}

	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		// TODO should handle v3.ErrInvalidSession error
		return nil, err
	}

	session.ProposalCompleted()

	if ret.Value == meta.StmRejected {
		if ret.Data != nil {

			return nil, getErrInData(ret.Data)
		}
		return nil, orpc.ErrSTMRejected
	}
	return ret.Data, nil
}

func getErrInData(d []byte) error {
	err := new(keeperpb.Error)
	err2 := proto.Unmarshal(d, err)
	if err2 != nil {
		return err2
	}

	return xerrors.WithMessage(orpc.Errno(err.Code), err.Msg)
}
