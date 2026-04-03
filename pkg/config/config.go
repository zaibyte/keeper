// Package config implements method of parsing keeper server's config.
package config

import (
	"github.com/zaibyte/zaipkg/app"
	"github.com/zaibyte/zaipkg/xraft"
)

// Config is the keeper server configuration.
type Config struct {
	App  app.Config   `toml:"app"`
	Raft xraft.Config `toml:"raft"`
	ZBuf ZBufConfig   `toml:"zbuf"`
}

// Adjust is used to Adjust the keeper configurations.
func (c *Config) Adjust() error {

	c.Raft.Adjust()
	c.ZBuf.adjust()

	return nil
}
