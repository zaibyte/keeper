package raft

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/zaipkg/xraft"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
)

// RaftCluster providing strong consistence distributed service for Keeper.
type RaftCluster struct {
	NodeID uint64

	cfg *xraft.Config
	rc  config.Config
	nh  *dragonboat.NodeHost

	ctx context.Context
}

func (c *RaftCluster) GetLeaderID() (uint64, bool, error) {
	return c.nh.GetLeaderID(c.GetClusterID())
}

func (c *RaftCluster) GetMember(ctx context.Context) (map[uint64]string, error) {
	m, err := c.nh.SyncGetClusterMembership(ctx, c.GetClusterID())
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

func (c *RaftCluster) GetAllZBufs(ctx context.Context) ([]*metapb.ZBuf, error) {
	panic("implement me")
}

func (c *RaftCluster) GetZBuf(ctx context.Context, id uint32) (*metapb.ZBuf, error) {
	panic("implement me")
}

func (c *RaftCluster) RemoveZBuf(ctx context.Context, id uint32) error {
	panic("implement me")
}

func (c *RaftCluster) GetAllGroups(ctx context.Context) ([]*metapb.Group, error) {
	panic("implement me")
}

func (c *RaftCluster) GetGroup(ctx context.Context, id uint32) (*metapb.Group, error) {
	panic("implement me")
}

func (c *RaftCluster) GetWritableGroups(ctx context.Context, cnt map[uint64]uint32) (map[uint64]*metapb.Groups, error) {
	panic("implement me")
}

func (c *RaftCluster) HandleZBufHeartbeat(req *keeperpb.ZBufHeartbeatRequest) error {
	panic("implement me")
}

func (c *RaftCluster) HandleExtentHeartbeat(req *keeperpb.ExtentHeartbeatRequest) error {
	panic("implement me")
}

func (c *RaftCluster) GetClusterID() uint64 {
	return c.cfg.RaftNode.ClusterID
}

// NewRaftCluster creates a RaftCluster instance.
func NewRaftCluster(cfg *xraft.Config) (*RaftCluster, error) {

	setLogger()

	// raft config.
	rc := config.Config{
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
	nhc := config.NodeHostConfig{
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

	return &RaftCluster{NodeID: rc.NodeID, cfg: cfg, rc: rc, nh: nh}, nil
}

func (c *RaftCluster) Start() error {

	initialMembers := c.cfg.Member.InitialMembers
	nh := c.nh
	if err := nh.StartCluster(initialMembers, c.cfg.Member.Join, core.NewSTM, c.rc); err != nil {
		return err
	}

	return nil
}

func (c *RaftCluster) Stop() {
	c.nh.Stop()
}
