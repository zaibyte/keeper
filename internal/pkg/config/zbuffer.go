/*
 * Copyright (c) 2020. Temple3x (temple3x@gmail.com)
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

package config

import (
	"g.tesamc.com/IT/zaipkg/config"
)

type BufferConfig struct {
	// Write Buffer.
	// FaultDomain is the Replica/Redundancy's physical distance.
	// Available value: "none"/"node"
	// Default: "node"
	// Warn: if "none", you won't offline any node.
	FaultDomain string `toml:"fault_domain"`

	WriteSync bool `toml:"write_sync"`

	// EnableRepair enables repair jobs if buffer nodes offline/broken.
	// Default: false
	// ps:
	// You can't regard buffer as permanent storage tier.
	EnableRepair bool `toml:"enable_repair"`
	// If Present writable buffer group < MinWritable , make new buffer groups.
	// Default: 24
	MinWritable int `toml:"min_writable"`
	// If Present writable tiny buffer group < MinWritableTiny , make new buffer tiny groups.
	// Default: 8
	MinWritableTiny int `toml:"min_writable_tiny"`
}

const replicas = 3

const (
	defaultMinWritable     = 24
	defaultMinWritableTiny = 8
)

// TODO disk rack
const (
	noneFaultDomain    = "none" // for test env.
	nodeFaultDomain    = "node" // for production env.
	defaultFaultDomain = nodeFaultDomain
)

var faultDomains = []string{noneFaultDomain, nodeFaultDomain}

func (c *BufferConfig) adjust() {
	c.adjustFaultDomain()

	if c.Replicas != 2 && c.Replicas != 3 {
		c.Replicas = 0
	}
	config.Adjust(&c.Replicas, config2.defaultReplicas)

	config.Adjust(&c.MinWritable, defaultMinWritable)

	config.Adjust(&c.MinWritableTiny, defaultMinWritableTiny)
}

func (c *BufferConfig) adjustFaultDomain() {

	config.Adjust(&c.FaultDomain, defaultFaultDomain)

	if !isValidFaultDomain(c.FaultDomain) {
		c.FaultDomain = defaultFaultDomain
	}
}

func isValidFaultDomain(faultDomain string) bool {
	for _, f := range faultDomains {
		if faultDomain == f {
			return true
		}
	}
	return false
}
