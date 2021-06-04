// Package config implements method of parsing keeper server's config.
package config

import (
	"time"

	"g.tesamc.com/IT/zaipkg/typeutil"

	"g.tesamc.com/IT/zaipkg/app"
	"g.tesamc.com/IT/zaipkg/config"
	"g.tesamc.com/IT/zaipkg/xraft"
)

// Config is the keeper server configuration.
type Config struct {
	App  app.Config   `toml:"app"`
	Raft xraft.Config `toml:"raft"`

	ZBuf BufferConfig `toml:"zbuf"`

	HeartbeatStreamBindInterval typeutil.Duration `toml:"heartbeat_stream_bind_interval"`
}

const defaultHeartbeatStreamRebindInterval = time.Minute

// Adjust is used to Adjust the keeper configurations.
func (c *Config) Adjust() error {

	config.Adjust(&c.HeartbeatStreamBindInterval, defaultHeartbeatStreamRebindInterval)

	c.Raft.Adjust()

	// It's a good choice that use boxID as clusterID.
	// Because each box will have only one cluster, and one cluster will only service one box.
	config.Adjust(&c.Raft.RaftNode.ClusterID, uint64(c.App.BoxID))

	return nil
}
