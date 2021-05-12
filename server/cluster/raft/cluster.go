package raft

import (
	"context"
	"encoding/binary"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"g.tesamc.com/IT/zaipkg/xraft"
	"g.tesamc.com/IT/zproto/pkg/metapb"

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

func (c *Cluster) GetVersion(ctx context.Context) (uint64, error) {

	exp := &stmpb.Expression{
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

func (c *Cluster) AddMember(ctx context.Context, nodeID uint64, addr string) error {
	session, err := c.nh.SyncGetSession(ctx, c.ClusterID)
	if err != nil {
		return err
	}

	key := make([]byte, 8)
	binary.LittleEndian.PutUint64(key, nodeID)

	exp := &stmpb.Expression{
		Scope:  ScopeMember,
		Action: ActionMemberAdd,
		Key:    key,
		Value:  []byte(addr),
	}

	cmd, err := exp.Marshal()
	if err != nil {
		return 0, err
	}

	ret, err := c.nh.SyncPropose(ctx, session, cmd)
	if err != nil {
		return 0, err
	}
	// GetVersion is a special propose, we're using Value as result.
	return ret.Value, nil
}

func (c *Cluster) GetMember(ctx context.Context) (map[uint64]string, error) {
	m, err := c.nh.SyncGetClusterMembership(ctx, c.ClusterID)
	if err != nil {
		return nil, err
	}
	ret := m.Nodes
	if len(m.Removed) != 0 {
		for id := range m.Removed {
			delete(ret, id)
		}
	}

	return ret, nil
}

func (c *Cluster) GetAllZBufs(ctx context.Context) ([]*metapb.ZBuf, error) {
	panic("implement me")
}

func (c *Cluster) PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) error {
	panic("implement me")
}

func (c *Cluster) GetZBuf(ctx context.Context, id uint32) (*metapb.ZBuf, error) {
	panic("implement me")
}

func (c *Cluster) RemoveZBuf(ctx context.Context, id uint32) error {
	panic("implement me")
}

func (c *Cluster) GetAllGroups(ctx context.Context) ([]*metapb.Group, error) {
	panic("implement me")
}

func (c *Cluster) GetGroup(ctx context.Context, id uint32) (*metapb.Group, error) {
	panic("implement me")
}

func (c *Cluster) GetWritableGroups(ctx context.Context, cnt map[uint64]uint32) (map[uint64]*metapb.Groups, error) {
	panic("implement me")
}

func (c *Cluster) PutGroup(ctx context.Context, group *metapb.Group) error {
	panic("implement me")
}

func (c *Cluster) RemoveDisk(ctx context.Context, instanceID, diskID uint32) error {
	panic("implement me")
}

func (c *Cluster) AllocateDiskID(ctx context.Context) (diskID uint32, err error) {
	panic("implement me")
}

var _rc cluster.Cluster = new(Cluster)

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
