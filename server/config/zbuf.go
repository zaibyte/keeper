package config

import "g.tesamc.com/IT/zaipkg/config"

type BufferConfig struct {
	Replicas ReplicationConfig `toml:"replicas"`
	// If writable group < MinWritable , make new buffer groups.
	// key is extent version, value is min writable.
	MinWritable map[uint16]uint32 `toml:"min_writable"`
	PutPolicies []PutPolicy       `toml:"put_policies"`
}

const (
	defaultMinWritable = 24
)

// TODO add more checking
func (c *BufferConfig) adjust() {
	c.Replicas.adjust()
	for ver, min := range c.MinWritable {
		if min == 0 {
			c.MinWritable[ver] = defaultMinWritable
		}
	}
	if len(c.PutPolicies) == 0 {
		c.PutPolicies = make([]PutPolicy, 1)
		c.PutPolicies[0] = DefaultPutPolicy
	}
}

// Zai has four different location labels.
const (
	LocationLabelRack     = "rack"
	LocationLabelInstance = "instance"
	LocationLabelDisk     = "disk"
	LocationLabelNone     = "none"
)

var locationLabels = []string{LocationLabelRack, LocationLabelInstance, LocationLabelDisk, LocationLabelNone}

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

var defaultLocationLabel = LocationLabelInstance

func (c *ReplicationConfig) adjust() {
	config.Adjust(c.Replicas, defaultReplicas)

	if !isValidLocationLabel(c.LocationLabel) {
		c.LocationLabel = defaultLocationLabel
	}
	config.Adjust(&c.LocationLabel, defaultLocationLabel)
	return
}

func isValidLocationLabel(ll string) bool {
	for _, l := range locationLabels {
		if ll == l {
			return true
		}
	}
	return false
}

// PutPolicy is the policy of putting request, it defines the destination extent version of
// a certain size object.
//
// [Min, Max): Version, Grain is 4KB.
// e.g.
// [0, 4): 1 means object >= 0B && < 4KB will be put into version 1 extent.
// [0, 0): 2 means if object can't fit in any range or there is not enough extent in this range for putting,
// using extent version 2 for putting.
type PutPolicy struct {
	Min     uint16 `toml:"min"`
	Max     uint16 `toml:"max"`
	Version uint16 `toml:"version"`
}

// DefaultPutPolicy is the default put policy when there is no user-defined put policy.
var DefaultPutPolicy = PutPolicy{
	Min:     0,
	Max:     0,
	Version: 0,
}
