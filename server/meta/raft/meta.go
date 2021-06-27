package raft

import (
	"context"
	"encoding/binary"
	"time"

	"g.tesamc.com/IT/zaipkg/xerrors"

	"g.tesamc.com/IT/zaipkg/xdigest"

	"github.com/templexxx/tsc"

	"g.tesamc.com/IT/keeper/server/meta"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xraft"
	"g.tesamc.com/IT/zaipkg/xstrconv"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"github.com/lni/dragonboat/v3"
	rconfig "github.com/lni/dragonboat/v3/config"
)

// Meta implements meta.Client.
type Meta struct {
	ClusterID uint64
	NodeID    uint64

	cfg *xraft.Config
	rc  rconfig.Config
	nh  *dragonboat.NodeHost
}

var _ meta.Client = new(Meta) // Meta should implement meat.Client

// New creates a meta.Client instance which relies on a raft cluster.
func New(cfg *xraft.Config) (meta.Client, error) {

	setLogger() // Using zaipkg/xlog.

	// raft config.
	rc := rconfig.Config{
		NodeID:                 cfg.RaftNode.NodeID,
		ClusterID:              cfg.RaftNode.ClusterID,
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

	return &Meta{ClusterID: cfg.RaftNode.ClusterID, NodeID: rc.NodeID, cfg: cfg, rc: rc, nh: nh}, nil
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

	sm := &stmpb.Statement{
		Scope:  ScopeMember,
		Method: MethodKeeperGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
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

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)

	sm := &stmpb.Statement{
		Scope:  ScopeMember,
		Method: MethodKeeperAdd,
		Key:    key,
		Value:  []byte(addr),
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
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

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)
	sm := &stmpb.Statement{
		Scope:  ScopeMember,
		Method: MethodKeeperRemove,
		Key:    key,
	}
	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.Propose(session, cmd, 3*time.Second)
	if err != nil {
		return err
	}

	return nil
}

// ---- Implements meta.ZBufer ----//

type getZBufsRet struct {
	zBufs   []*metapb.ZBuf
	version uint64
}

func (c *Meta) GetZBufs(ctx context.Context, state metapb.ZBufState) (zBufs []*metapb.ZBuf, version uint64, err error) {

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, uint32(state))

	sm := &stmpb.Statement{
		Scope:  ScopeZBuf,
		Method: MethodZBufsGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, 0, err
	}

	if v == nil {
		return nil, 0, orpc.ErrNotFound
	}

	ret := v.(*getZBufsRet)

	return ret.zBufs, ret.version, nil
}

func (c *Meta) GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error) {

	sm := &stmpb.Statement{
		Scope:  ScopeZBuf,
		Method: MethodZBufGet,
		Key:    xstrconv.ToBytes(id),
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(*metapb.ZBuf), nil
}

func (c *Meta) PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error) {

	value, err := zBuf.Marshal()
	if err != nil {
		return nil, err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeZBuf,
		Method: MethodZBufPut,
		Key:    xstrconv.ToBytes(zBuf.GetId()),
		Value:  value,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return nil, err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}
	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return nil, err
	}

	resp := new(keeperpb.ZBufStateResponse)
	err = resp.Unmarshal(ret.Data)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *Meta) PutZBufParams(ctx context.Context, params *stmpb.ZBufParams) error {

	val, err := params.Marshal()
	if err != nil {
		return err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeZBuf,
		Method: MethodZBufParamsPut,
		Value:  val,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Meta) GetZBufParams(ctx context.Context) (params *stmpb.ZBufParams, err error) {

	sm := &stmpb.Statement{
		Scope:  ScopeZBuf,
		Method: MethodZBufParamsGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(*stmpb.ZBufParams), nil
}

// ---- Implements meta.Grouper ----//

func (c *Meta) GetGroups(ctx context.Context, state metapb.GroupState) ([]*metapb.Group, error) {

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, uint32(state))

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupsGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.Group), nil
}

func (c *Meta) GetGroup(ctx context.Context, id uint32) (*metapb.Group, error) {

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(*metapb.Group), nil
}

func (c *Meta) AddGroups(ctx context.Context, groups []*metapb.Group, version uint64) error {

	gps := &metapb.Groups{Groups: groups}
	value, err := gps.Marshal()
	if err != nil {
		return err
	}

	sm := &stmpb.Statement{
		Scope:   ScopeGroup,
		Method:  MethodGroupsAdd,
		Value:   value,
		Version: version,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return err
	}
	if ret.Value == meta.StmRejected {
		if ret.Data != nil {

			return getErrInData(ret.Data)
		}
		return orpc.ErrSTMRejected
	}
	return nil
}

func getErrInData(d []byte) error {
	err := new(keeperpb.Error)
	err2 := err.Unmarshal(d)
	if err2 != nil {
		return err2
	}

	return xerrors.WithMessage(orpc.Errno(err.Code), err.Msg)
}

func (c *Meta) UpdateExtents(ctx context.Context, exts []*metapb.Extent) (*metapb.Extents, error) {

	es := &metapb.Extents{Exts: exts}
	value, err := es.Marshal()
	if err != nil {
		return nil, err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodExtentsUpdate,
		Value:  value,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return nil, err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}
	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return nil, err
	}
	if ret.Value == meta.StmRejected {
		return nil, orpc.ErrSTMRejected
	}

	afterUpdate := new(metapb.Extents)
	_ = afterUpdate.Unmarshal(ret.Data)

	return afterUpdate, nil
}

// ---- Implements meta.Lifecycler ----//

func (c *Meta) ListOffline(ctx context.Context) ([]*metapb.DeviceScope, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodOfflineList,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.DeviceScope), nil
}

func (c *Meta) ListOfflineJob(ctx context.Context) ([]*metapb.OfflineJob, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodOfflineJobList,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.OfflineJob), nil
}

func (c *Meta) ListCollapse(ctx context.Context) ([]uint32, error) {

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodCollapseList,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]uint32), nil
}

func (c *Meta) RemoveCollapse(ctx context.Context, id uint32) error {

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodCollapseRemove,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Meta) OfflinePrepare(ctx context.Context, params *metapb.OfflinePrepareParams) (
	ret *meta.OfflinePrepareRet, err error) {

	val, err := params.Marshal()
	if err != nil {
		return nil, err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodOfflinePrepare,
		Value:  val,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	return v.(*meta.OfflinePrepareRet), nil
}

func (c *Meta) OfflineExec(ctx context.Context, params *metapb.OfflineExecParams) (err error) {

	val, err := params.Marshal()
	if err != nil {
		return err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodOfflineExec,
		Value:  val,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Meta) Remove(ctx context.Context, scope *metapb.DeviceScope) error {

	key, err := scope.Marshal()
	if err != nil {
		return err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodRemove,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Meta) Dump(ctx context.Context) (*stmpb.Dump, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodStmDump,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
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

func (c *Meta) Clean(ctx context.Context, expiration time.Duration) error {

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, uint64(expiration))

	sm := &stmpb.Statement{
		Scope:  ScopeLifeCycle,
		Method: MethodClean,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}
	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}
