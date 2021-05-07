package config

import (
	"fmt"
	"strconv"
	"strings"

	"g.tesamc.com/IT/zaipkg/config"
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type BufferConfig struct {
	Replicas ReplicationConfig `toml:"replicas"`
	// If writable group < MinWritable , make new buffer groups.
	// key is extent version, value is min writable.
	MinWritable map[uint16]uint32 `toml:"min_writable"`
	PutPolicies PutPolicies       `toml:"put_policies"`

	//
	//      high space stage         transition stage           low space stage
	//   |--------------------|-----------------------------|-------------------------|
	//   ^                    ^                             ^                         ^
	//   0       HighSpaceRatio * capacity       LowSpaceRatio * capacity          capacity
	//
	// LowSpaceRatio is the lowest usage ratio of disk which regraded as low space.
	// When in low space, disk space score increases to very large and varies inversely with available size.
	LowSpaceRatio float64 `toml:"low-space-ratio"`
	// HighSpaceRatio is the highest usage ratio of disk which regraded as high space.
	// High space means there is a lot of spare capacity, and disk space score varies directly with used size.
	HighSpaceRatio float64 `toml:"high-space-ratio"`
}

const (
	defaultMinWritable    = 24
	defaultLowSpaceRatio  = 0.8
	defaultHighSpaceRatio = 0.7
)

// TODO add more checking
func (c *BufferConfig) adjust() {
	c.Replicas.adjust()
	for ver, min := range c.MinWritable {
		if min == 0 {
			c.MinWritable[ver] = defaultMinWritable
		}
	}

	config.Adjust(&c.HighSpaceRatio, defaultHighSpaceRatio)
	config.Adjust(&c.LowSpaceRatio, defaultLowSpaceRatio)
}

// Zai has three different isolation levels.
const (
	IsolationInstance = "instance"
	IsolationDisk     = "disk"
	IsolationNone     = "none"
)

var ValidIsolationLevels = []string{IsolationInstance, IsolationDisk, IsolationNone}

// ReplicationConfig is the replication configuration.
type ReplicationConfig struct {
	// Replicas is the number of replicas for each extent.
	// Warning:
	// It can't be changed after a box set up.
	Replicas uint64 `toml:"replicas"`

	// The key specified the isolation level of replicas.
	// For example, "instance" means that we should place replicas to
	// different instance.
	IsolationLevel string `toml:"isolation-Level"`
	// IsolationLevels is the whole isolation levels under the IsolationLevel which specified above.
	IsolationLevels []string
}

const (
	defaultReplicas = 2 // In Tesamc, we will start at 2 replicas first for saving overhead.
)

var defaultIsolationLevel = IsolationInstance

func (c *ReplicationConfig) adjust() {
	config.Adjust(c.Replicas, defaultReplicas)

	if !isValidIsolation(c.IsolationLevel) {
		c.IsolationLevel = defaultIsolationLevel
	}
	config.Adjust(&c.IsolationLevel, defaultIsolationLevel)

	c.IsolationLevels = MakeIsolationLevels(c.IsolationLevel)

	return
}

func MakeIsolationLevels(level string) []string {
	switch level {
	case IsolationDisk:
		return []string{IsolationDisk, IsolationInstance}
	case IsolationInstance:
		return []string{IsolationInstance}
	default:
		return []string{}
	}
}

func isValidIsolation(ll string) bool {
	for _, l := range ValidIsolationLevels {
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
	Min        uint16 `toml:"min"`
	Max        uint16 `toml:"max"`
	Version    uint16 `toml:"version"`
	PreferDisk uint16 `toml:"prefer_disk"`
}

// DefaultExtVersion is the default put policy when there is no user-defined put policy.
// If there is no avail put policy, using ext.v2, because ext.v2 should have the bigger capacity in production env
// (it'll be deployed on SATA).
const DefaultExtVersion = settings.ExtV1

type PutPolicies []PutPolicy

// GetPreferGroup get prefer group version & disk type by put policies.
func (pp PutPolicies) GetPreferGroup(objSize uint64) uint16 {

	grains := uint16(objSize / uid.GrainSize)
	for _, p := range pp { // Here ignore illegal(dup) policies.
		if grains >= p.Min && grains < p.Max {
			return p.Version
		}
	}

	return DefaultExtVersion
}

// MakeGroupAttr makes group prefer attr: version & prefer_disk.
func MakeGroupAttr(version, diskType uint32) uint64 {
	return uint64(version)<<32 | uint64(diskType)
}

// ParseGroupAttr parses group attr to version & prefer_disk.
func ParseGroupAttr(a uint64) (version, diskType uint32) {
	diskType = uint32(a)
	version = uint32(a >> 32)
	return
}

// GroupAttrToStr converts group attr to string.
func GroupAttrToStr(a uint64) string {
	v, d := ParseGroupAttr(a)
	ds := metapb.DiskType(d).String()
	return fmt.Sprintf("ext.v%d-%s", v, ds)
}

func ParseGroupAttrFromStr(s string) uint64 {
	s = strings.TrimPrefix(s, "ext.v")
	ss := strings.Split(s, "-")
	vi, err := strconv.Atoi(ss[0])
	if err != nil {
		panic(err)
	}
	v := uint32(vi)
	d := uint32(metapb.DiskType_value[ss[1]])
	return MakeGroupAttr(v, d)
}
