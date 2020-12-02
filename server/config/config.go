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
	"log"
	"time"

	"g.tesamc.com/IT/zaipkg/config"
	"g.tesamc.com/IT/zaipkg/metricutil"
	"g.tesamc.com/IT/zaipkg/typeutil"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xraft"
	"github.com/BurntSushi/toml"
)

const defaultStoreAfterDays = 90

// Config is the keeper server configuration.
type Config struct {
	// Every keeper belongs to a certain box.
	// boxID: [1, 255)
	BoxID int64 `toml:"box_id"`
	// Every keeper instance has its own unique instanceID
	// (Must be different with other keepers).
	InstanceID string `toml:"instance-id"`

	Log xlog.Config `toml:"log"`

	Raft xraft.Config `toml:"raft"`

	Metric metricutil.Config `toml:"metric"`

	Replication ReplicationConfig `toml:"replication"`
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

var defaultLocationLabels = []string{"none"}

func (c *ReplicationConfig) adjust() {
	config.Adjust(c.Replicas, defaultReplicas)
	var ll []string = c.LocationLabels
	config.Adjust(&ll, defaultLocationLabels)
	c.LocationLabels = ll
	return
}

const (
	defaultMetricsPushInterval = 15 * time.Second
)

func Load() {
	cfg := new(Config)
	meta := config.Load(cfg)
	err := cfg.validate()
	if err != nil {
		log.Fatalln(err)
	}
	err = cfg.adjust(meta)
	if err != nil {
		log.Fatalln(err)
	}
}

// validate is used to validate if some configurations are right.
func (c *Config) validate() error {
	if c.BoxID <= 0 || c.BoxID >= 256 {
		return errors.New("illegal boxID, boxID should be: [1, 256)")
	}

	if c.InstanceID == "" {
		return errors.New("instanceID can not be empty")
	}

	return nil
}

// adjust is used to adjust the keeper configurations.
func (c *Config) adjust(meta *toml.MetaData) error {

	if err := c.validate(); err != nil {
		return err
	}

	config.Adjust(&c.Metric.PushInterval.Duration, defaultMetricsPushInterval)

	config.Adjust(&c.Metric.PushJob, c.InstanceID)

	c.Replication.adjust()

	return nil
}
