package raft

import (
	"context"
	"encoding/binary"
	"time"

	"g.tesamc.com/IT/zaipkg/xdigest"

	"github.com/templexxx/tsc"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zaipkg/xraft"
	"g.tesamc.com/IT/zaipkg/xstrconv"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"github.com/lni/dragonboat/v3"
	rconfig "github.com/lni/dragonboat/v3/config"
)

// Cluster providing strong consistence distributed service for Keeper.
type Cluster struct {
	ClusterID uint64
	NodeID    uint64

	cfg *xraft.Config
	rc  rconfig.Config
	nh  *dragonboat.NodeHost
}

var _ cluster.Cluster = new(Cluster) // Cluster should implement cluster.Cluster

// NewRaftCluster creates a RaftCluster instance.
func NewRaftCluster(cfg *xraft.Config) (*Cluster, error) {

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

	return &Cluster{ClusterID: cfg.RaftNode.ClusterID, NodeID: rc.NodeID, cfg: cfg, rc: rc, nh: nh}, nil
}

func (c *Cluster) Start() error {

	initialMembers := c.cfg.Member.InitialMembers
	nh := c.nh
	if err := nh.StartCluster(initialMembers, c.cfg.Member.Join, NewISTM, c.rc); err != nil {
		return err
	}

	return nil
}

func (c *Cluster) Stop() {
	c.nh.Stop()
}

func (c *Cluster) GetVersion(ctx context.Context) (uint64, error) {

	sm := &stmpb.Statement{
		Scope: ScopeVersion,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

func (c *Cluster) GetClusterID() uint64 {
	return c.ClusterID
}

func (c *Cluster) GetNodeID() uint64 {
	return c.NodeID
}

func (c *Cluster) GetLeaderID() (uint64, bool, error) {

	return c.nh.GetLeaderID(c.ClusterID)
}

func (c *Cluster) GetKeepers(ctx context.Context) (*keeperpb.GetMemberResponse, error) {

	sm := &stmpb.Statement{
		Scope:  ScopeKeeper,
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
		for id := range m.Removed {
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

func (c *Cluster) AddKeeper(ctx context.Context, nodeID uint64, addr string) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)

	sm := &stmpb.Statement{
		Scope:  ScopeKeeper,
		Method: MethodKeeperAdd,
		Key:    key,
		Value:  []byte(addr),
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Cluster) AddNode(ctx context.Context, nodeID uint64, addr string) error {

	return c.nh.SyncRequestAddNode(ctx, c.ClusterID, nodeID, addr, 0)
}

func (c *Cluster) RemoveNode(ctx context.Context, nodeID uint64) error {

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)
	sm := &stmpb.Statement{
		Scope:  ScopeKeeper,
		Method: MethodKeeperRemove,
		Key:    key,
	}
	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second)
	if err != nil {
		return err
	}

	return c.nh.SyncRequestDeleteNode(ctx, c.ClusterID, nodeID, 0)
}

func (c *Cluster) GetAllZBufs(ctx context.Context) ([]*metapb.ZBuf, error) {

	sm := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.ZBuf), nil
}

func (c *Cluster) PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error) {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}

	key := []byte(zBuf.GetId())

	value, err := zBuf.Marshal()
	if err != nil {
		return nil, err
	}

	sm := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufPut,
		Key:    key,
		Value:  value,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return nil, err
	}

	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return nil, err
	}

	if ret.Value != cluster.StmApplied {
		return nil, orpc.ErrSTMRejected // Must not be ErrSTMNotImplemented.
	}

	if ret.Data == nil {
		return nil, nil
	}

	resp := new(keeperpb.ZBufStateResponse)
	err = resp.Unmarshal(ret.Data)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *Cluster) GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error) {

	key := []byte(id)

	sm := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufGet,
		Key:    key,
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

func (c *Cluster) OfflineZBuf(ctx context.Context, id string, params *stmpb.OfflineParams) error {

	val, err := params.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := []byte(id)

	sm := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufOffline,
		Key:    key,
		Value:  val,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) RemoveZBuf(ctx context.Context, id string) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := []byte(id)

	sm := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufRemove,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) OfflineDisk(ctx context.Context, diskID string, params *stmpb.OfflineParams) error {

	val, err := params.Marshal()
	if err != nil {
		return err
	}

	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := []byte(diskID)

	sm := &stmpb.Statement{
		Scope:  ScopeDisk,
		Method: MethodDiskOffline,
		Key:    key,
		Value:  val,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) RemoveDisk(ctx context.Context, diskID string) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := []byte(diskID)

	sm := &stmpb.Statement{
		Scope:  ScopeDisk,
		Method: MethodDiskRemove,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) GetAllGroups(ctx context.Context) ([]*metapb.Group, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupGet,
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

func (c *Cluster) GetGroup(ctx context.Context, id uint32) (*metapb.Group, error) {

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

func (c *Cluster) GetExtent(ctx context.Context, instanceID, diskID string, extID uint32) ([]*metapb.Extent, error) {

	key := make([]byte, uid.InstanceIDLen+uid.DiskIDLen+4)
	copy(key[:uid.InstanceIDLen], xstrconv.ToBytes(instanceID))
	copy(key[uid.InstanceIDLen:uid.InstanceIDLen+uid.DiskIDLen], xstrconv.ToBytes(diskID))
	binary.LittleEndian.PutUint32(key[uid.InstanceIDLen+uid.DiskIDLen:], extID)

	sm := &stmpb.Statement{
		Scope:  ScopeExtent,
		Method: MethodExtentGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.Extent), nil
}

func (c *Cluster) PutExtents(ctx context.Context, exts *metapb.Extents, version uint64) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	value, err := exts.Marshal()
	if err != nil {
		return err
	}

	method := uint32(MethodExtentPut)
	if version != 0 {
		method = MethodExtentAdd
	}

	sm := &stmpb.Statement{
		Scope:   ScopeExtent,
		Method:  method,
		Value:   value,
		Version: version,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose extent async.
	return err
}

func (c *Cluster) GetWritableGroups(ctx context.Context, cnt map[uint64]uint32) (map[uint64]*metapb.Groups, error) {
	key := make([]byte, len(cnt)*(8+4))
	i := 0
	for attr, n := range cnt {
		binary.LittleEndian.PutUint64(key[i*12:i*12+8], attr)
		binary.LittleEndian.PutUint32(key[i*12+8:i*12+12], n)
		i++
	}

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupWritable,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, sm)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(map[uint64]*metapb.Groups), nil
}

func (c *Cluster) ListCollapse(ctx context.Context) ([]uint32, error) {

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupCollapse,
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

func (c *Cluster) RemoveCollapse(ctx context.Context, id uint32) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	sm := &stmpb.Statement{
		Scope:  ScopeGroup,
		Action: MethodGroupCollapseRemove,
		Key:    key,
	}

	cmd, err := sm.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Cluster) ListOffline(ctx context.Context) ([]*metapb.OfflineJob, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeOffline,
		Method: MethodOfflineGet,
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

func (c *Cluster) Dump(ctx context.Context) (*stmpb.Dump, error) {
	sm := &stmpb.Statement{
		Scope:  ScopeSTM,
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
