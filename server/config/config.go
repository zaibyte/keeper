/*
 * Copyright (c) 2020. Temple3x (temple3x@gmail.com)
 * Copyright 2017 PingCAP, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Package config implements method of parsing keeper server's config.
package config

import (
	"errors"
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

	Deletion DeleteConfig `toml:"deletion"`
	ZBuf     BufferConfig `toml:"zbuf"`

	HeartbeatStreamBindInterval typeutil.Duration `toml:"heartbeat_stream_bind_interval"`
}

// 1Mi objects, it's enough for most cases.
const defaultDeletePending = 1024 * 1024

// TODO use diodes drop if full
type DeleteConfig struct {
	// Pending is the maximum number of objects which in delete queue will hold.
	// The queue will drop message if full and won't guarantee order.
	// It's ok because we'll always have a meta service in front of Zai, and this meta service will provide
	// consensus guarantee. The only issues caused by lost messages is a bit garbage on disk.
	Pending int64 `toml:"pending"`
}

// Validate is used to Validate if some configurations are right.
func (c *Config) Validate() error {
	if c.App.BoxID <= 0 || c.App.BoxID >= 256 {
		return errors.New("illegal boxID, boxID should be: [1, 256)")
	}

	if c.App.InstanceID == 0 {
		return errors.New("instanceID can not be 0")
	}

	return nil
}

const defaultHeartbeatStreamRebindInterval = time.Minute

// Adjust is used to Adjust the keeper configurations.
func (c *Config) Adjust() error {

	if err := c.Validate(); err != nil {
		return err
	}

	config.Adjust(&c.Deletion.Pending, defaultDeletePending)
	config.Adjust(&c.HeartbeatStreamBindInterval, defaultHeartbeatStreamRebindInterval)

	c.Raft.Adjust()

	// It's a good choice that use boxID as clusterID,
	// and instanceID as nodeID.
	// Because each box will have only one cluster, and one cluster will only service one box.
	// And in each box, the instanceID is unique.
	config.Adjust(&c.Raft.RaftNode.ClusterID, uint64(c.App.BoxID))
	config.Adjust(&c.Raft.RaftNode.NodeID, uint64(c.App.InstanceID))

	return nil
}
