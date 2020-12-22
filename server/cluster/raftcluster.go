package cluster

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
	ID uint64

	cfg *xraft.Config
	rc  config.Config
	nh  *dragonboat.NodeHost

	ctx context.Context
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

	return &RaftCluster{ID: rc.NodeID, cfg: cfg, rc: rc, nh: nh}, nil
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

func (c *RaftCluster) GetID() uint64 {
	return c.ID
}

func (c *RaftCluster) GetZBuf(id uint32) *metapb.ZBuf {
	return nil // TODO wait stm binary order encode/decode
}

func (c *RaftCluster) GetZBufs() []*metapb.ZBuf {

	return nil // TODO how to get the notify
}

func (c *RaftCluster) HandleZBufHeartbeat(req *keeperpb.ZBufHeartbeatRequest) error {
	return nil
}

func (c *RaftCluster) HandleExtentHeartbeat(req *keeperpb.ExtentHeartbeatRequest) error {
	return nil
}

func (c *RaftCluster) GetGroup(id uint32) *keeperpb.Group {
	return nil
}

func (c *RaftCluster) GetGroups() map[uint32]*keeperpb.Group {
	return nil
}
