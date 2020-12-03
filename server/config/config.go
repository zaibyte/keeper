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
	"g.tesamc.com/IT/zaipkg/typeutil"
	"g.tesamc.com/IT/zaipkg/xraft"
)

// Config is the keeper server configuration.
type Config struct {
	App  zcfg.App     `toml:"app"`
	Raft xraft.Config `toml:"raft"`

	Metric metricutil.Config `toml:"metric"`

	Replication ReplicationConfig `toml:"replication"`
}

// Zai has four different location labels.
// TODO may make it strict no priorities
const (
	LocationLabelRack     = "rack"
	LocationLabelInstance = "instance"
	LocationLabelDisk     = "disk"
	LocationLabelNone     = "none"
)

// ReplicationConfig is the replication configuration.
type ReplicationConfig struct {
	// Replicas is the number of replicas for each extent.
	Replicas uint64 `toml:"replicas"`

	// The label keys specified the location of a store.
	// The priorities is implied by the order of label keys.
	// For example, ["rack", "instance"] means that we should place replicas to
	// different racks first, then to different instances if we don't have enough racks.
	LocationLabels typeutil.StringSlice `toml:"location-labels"`
}

const (
	defaultReplicas = 3
)

var defaultLocationLabels = []string{LocationLabelNone}

func (c *ReplicationConfig) adjust() {
	zcfg.Adjust(c.Replicas, defaultReplicas)
	var ll []string = c.LocationLabels
	zcfg.Adjust(&ll, defaultLocationLabels)
	c.LocationLabels = ll
	return
}

const (
	defaultMetricsPushInterval = 15 * time.Second
)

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
