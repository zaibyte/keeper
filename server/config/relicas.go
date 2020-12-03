package config

import zcfg "g.tesamc.com/IT/zaipkg/config"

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
	defaultReplicas = 2 // In Tesamc, we will start at 2 replicas first for saving overhead.
)

var defaultLocationLabels = LocationLabelInstance

func (c *ReplicationConfig) adjust() {
	zcfg.Adjust(c.Replicas, defaultReplicas)
	zcfg.Adjust(&c.LocationLabel, defaultLocationLabels)
	return
}
