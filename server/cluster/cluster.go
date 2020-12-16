package cluster

import (
	"g.tesamc.com/IT/keeper/server/stm"

	"g.tesamc.com/IT/zaipkg/xraft"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/config"
)

// Cluster providing strong consistence distributed service for Keeper.
type Cluster struct {
	cfg *xraft.Config
	rc  config.Config
	nh  *dragonboat.NodeHost
}

// New creates a Cluster instance.
func New(cfg *xraft.Config) (*Cluster, error) {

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

	return &Cluster{cfg: cfg, rc: rc, nh: nh}, nil
}

func (c *Cluster) Start() error {

	initialMembers := c.cfg.Member.InitialMembers
	nh := c.nh
	if err := nh.StartCluster(initialMembers, c.cfg.Member.Join, stm.New, c.rc); err != nil {
		return err
	}

	return nil
}

func (c *Cluster) Stop() {
	c.nh.Stop()
}
