package raft

import (
	"context"
	"encoding/binary"
	"time"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xraft"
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

	setLogger()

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
	if err := nh.StartCluster(initialMembers, c.cfg.Member.Join, NewSTM, c.rc); err != nil {
		return err
	}

	return nil
}

func (c *Cluster) Stop() {
	c.nh.Stop()
}

func (c *Cluster) GetVersion(ctx context.Context) (uint64, error) {

	exp := &stmpb.Statement{
		Scope: ScopeVersion,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

func (c *Cluster) GetClusterID() uint64 {
	return c.ClusterID
}

func (c *Cluster) GetLeaderID() (uint64, bool, error) {

	return c.nh.GetLeaderID(c.ClusterID)
}

func (c *Cluster) GetKeepers(ctx context.Context) (map[uint64]string, error) {

	exp := &stmpb.Statement{
		Scope:  ScopeKeeper,
		Method: MethodKeeperGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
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

	return kpMem, nil
}

func (c *Cluster) AddKeeper(ctx context.Context, nodeID uint64, addr string) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)

	exp := &stmpb.Statement{
		Scope:  ScopeKeeper,
		Method: MethodKeeperAdd,
		Key:    key,
		Value:  []byte(addr),
	}

	cmd, err := exp.Marshal()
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
	exp := &stmpb.Statement{
		Scope:  ScopeKeeper,
		Method: MethodKeeperRemove,
		Key:    key,
	}
	cmd, err := exp.Marshal()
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

	exp := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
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

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, zBuf.GetId())

	value, err := zBuf.Marshal()
	if err != nil {
		return nil, err
	}

	exp := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufPut,
		Key:    key,
		Value:  value,
	}

	cmd, err := exp.Marshal()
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

func (c *Cluster) GetZBuf(ctx context.Context, id uint32) (*metapb.ZBuf, error) {

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	exp := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(*metapb.ZBuf), nil
}

func (c *Cluster) OfflineZBuf(ctx context.Context, id uint32, reason metapb.OfflineReason) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	val := make([]byte, 4)
	binary.LittleEndian.PutUint32(val, uint32(reason))

	exp := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufOffline,
		Key:    key,
		Value:  val,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) RemoveZBuf(ctx context.Context, id uint32) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, id)

	exp := &stmpb.Statement{
		Scope:  ScopeZbuf,
		Method: MethodZbufRemove,
		Key:    key,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) OfflineDisk(ctx context.Context, diskID uint32, reason metapb.OfflineReason) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key, diskID)

	val := make([]byte, 4)
	binary.LittleEndian.PutUint32(val, uint32(reason))

	exp := &stmpb.Statement{
		Scope:  ScopeDisk,
		Method: MethodDiskOffline,
		Key:    key,
		Value:  val,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) RemoveDisk(ctx context.Context, diskID uint32) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 4)
	binary.LittleEndian.PutUint32(key[:4], diskID)

	exp := &stmpb.Statement{
		Scope:  ScopeDisk,
		Method: MethodDiskRemove,
		Key:    key,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.Propose(session, cmd, 3*time.Second) // It's okay to propose zbuf async.
	return err
}

func (c *Cluster) AllocateDiskID(ctx context.Context) (diskID uint32, err error) {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return 0, err
	}

	exp := &stmpb.Statement{
		Scope: ScopeDiskID,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return 0, err
	}

	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return 0, err
	}
	return uint32(ret.Value), err
}

func (c *Cluster) GetAllGroups(ctx context.Context) ([]*metapb.Group, error) {
	exp := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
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

	exp := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(*metapb.Group), nil
}

func (c *Cluster) GetExtent(ctx context.Context, instanceID, diskID, extID uint32) ([]*metapb.Extent, error) {

	key := make([]byte, 12)
	binary.LittleEndian.PutUint32(key[:4], instanceID)
	binary.LittleEndian.PutUint32(key[4:8], diskID)
	binary.LittleEndian.PutUint32(key[8:12], extID)

	exp := &stmpb.Statement{
		Scope:  ScopeExtent,
		Method: MethodExtentGet,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.Extent), nil
}

func (c *Cluster) PutExtent(ctx context.Context, exts *metapb.Extents, version uint64) error {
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

	exp := &stmpb.Statement{
		Scope:   ScopeExtent,
		Method:  method,
		Value:   value,
		Version: version,
	}

	cmd, err := exp.Marshal()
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

	exp := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupWritable,
		Key:    key,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.(map[uint64]*metapb.Groups), nil
}

func (c *Cluster) ListCollapse(ctx context.Context) ([]uint32, error) {

	exp := &stmpb.Statement{
		Scope:  ScopeGroup,
		Method: MethodGroupCollapse,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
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

	exp := &stmpb.Statement{
		Scope:  ScopeGroup,
		Action: MethodGroupCollapseRemove,
		Key:    key,
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return err
	}

	_, err = c.nh.SyncPropose(ctx, session, cmd)
	return err
}

func (c *Cluster) ListOffline(ctx context.Context) ([]*metapb.OfflineJob, error) {
	exp := &stmpb.Statement{
		Scope:  ScopeOffline,
		Method: MethodOfflineGet,
	}

	v, err := c.nh.SyncRead(ctx, c.ClusterID, exp)
	if err != nil {
		return nil, err
	}

	if v == nil {
		return nil, orpc.ErrNotFound
	}

	return v.([]*metapb.OfflineJob), nil
}
