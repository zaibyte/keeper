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

	"g.tesamc.com/IT/zaipkg/config"
	zcfg "g.tesamc.com/IT/zaipkg/config"
	"g.tesamc.com/IT/zaipkg/metricutil"
	"g.tesamc.com/IT/zaipkg/xraft"
)

// Config is the keeper server configuration.
type Config struct {
	App  zcfg.App     `toml:"app"`
	Raft xraft.Config `toml:"raft"`

	Metric metricutil.Config `toml:"metric"`

	Replication ReplicationConfig `toml:"replication"`
	Deletion    DeleteConfig      `toml:"deletion"`
}

// Zai has four different location labels.
const (
	LocationLabelRack     = "rack"
	LocationLabelInstance = "instance"
	LocationLabelDisk     = "disk"
	LocationLabelNone     = "none"
)

// ReplicationConfig is the replication configuration.
type ReplicationConfig struct {
	// Replicas is the number of replicas for each extent.
	// Warning:
	// It can't be changed after a box set up.
	Replicas uint64 `toml:"replicas"`

	// The label key specified the location of a store.
	// For example, "rack" means that we should place replicas to
	// different racks.
	LocationLabel string `toml:"location-label"`
}

const (
	defaultReplicas = 3
)

var defaultLocationLabels = LocationLabelInstance

func (c *ReplicationConfig) adjust() {
	zcfg.Adjust(c.Replicas, defaultReplicas)
	zcfg.Adjust(&c.LocationLabel, defaultLocationLabels)
	return
}

const (
	defaultMetricsPushInterval = 15 * time.Second
)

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

	if c.App.InstanceID == "" {
		return errors.New("instanceID can not be empty")
	}

	return nil
}

// Adjust is used to Adjust the keeper configurations.
func (c *Config) Adjust() error {

	if err := c.Validate(); err != nil {
		return err
	}

	config.Adjust(&c.Metric.PushInterval.Duration, defaultMetricsPushInterval)

	config.Adjust(&c.Metric.PushJob, c.App.InstanceID)

	c.Replication.adjust()

	return nil
}
