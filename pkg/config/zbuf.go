package config

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/zaibyte/zaipkg/extutil"

	"github.com/zaibyte/zproto/pkg/stmpb"

	"github.com/zaibyte/zaipkg/typeutil"

	"github.com/zaibyte/zaipkg/config"
	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zproto/pkg/metapb"
)

// ZBufConfig is configs of zBuf.
// Some options will be put into meta and never changed in the whole lifetime of box.
type ZBufConfig struct {
	Replicas ReplicationConfig `toml:"replicas"`
	// If writable group < MinWritable , make new groups.
	// key is group_attr_str, value is min writable.
	MinWritable map[string]uint32 `toml:"min_writable"`
	PutPolicies PutPolicies       `toml:"put_policies"`

	// If disk's left space is smaller than it, no new extent will be created on it.
	// TODO supports various extent config, in present, it's just ext.v1's default size.
	MinDiskSpace typeutil.ByteSize `toml:"min_disk_space"`

	ExtV1SegmentSize typeutil.ByteSize `toml:"ext_v_1_segment_size"`

	Params *stmpb.ZBufParams
}

const (
	defaultMinWritable = 24
)

var defaultMinDiskSpace = typeutil.ByteSize(extutil.GetExtV1Preallocate(0)) // 256GiB + 1GiB

func (c *ZBufConfig) adjust() {
	c.Replicas.adjust()

	if c.MinWritable == nil {
		c.MinWritable = make(map[string]uint32)
		c.MinWritable[GroupAttrToStr(DefaultGroupAttr)] = defaultMinWritable
		c.MinWritable[GroupAttrToStr(v1nvmeAttr)] = defaultMinWritable
	}

	if c.PutPolicies == nil {
		c.PutPolicies = make([]PutPolicy, 1)
		c.PutPolicies[0] = PutPolicy{
			Min:            0,
			Max:            0,
			Version:        uint32(settings.ExtV1),
			PreferDisk:     metapb.DiskType_Disk_SATA.String(),
			PreferDiskCode: uint32(metapb.DiskType_Disk_SATA),
		}
	}

	for attr, min := range c.MinWritable {
		if min == 0 {
			c.MinWritable[attr] = defaultMinWritable
		}
	}

	config.Adjust(&c.MinDiskSpace, defaultMinDiskSpace)
	config.Adjust(&c.ExtV1SegmentSize, settings.DefaultV1SegmentSize)

	c.Params = &stmpb.ZBufParams{
		Replicas:   uint32(c.Replicas.Replicas),
		ExtsParams: extutil.MakeExtParamsV1(c.ExtV1SegmentSize),
	}
}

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

func (c *ReplicationConfig) adjust() {
	config.Adjust(c.Replicas, settings.DefaultReplicas)

	if !isValidIsolation(c.IsolationLevel) {
		c.IsolationLevel = settings.DefaultIsolationLevel
	}
	config.Adjust(&c.IsolationLevel, settings.DefaultIsolationLevel)

	c.IsolationLevels = MakeIsolationLevels(c.IsolationLevel)

	return
}

func MakeIsolationLevels(level string) []string {
	switch level {
	case settings.IsolationNone:
		return []string{}
	case settings.IsolationDisk:
		return []string{settings.IsolationDisk, settings.IsolationInstance}
	case settings.IsolationInstance:
		return []string{settings.IsolationInstance}
	default:
		panic(fmt.Sprintf("illegal isolation level: %s", level))
	}
}

func isValidIsolation(ll string) bool {
	for _, l := range settings.ValidIsolationLevels {
		if ll == l {
			return true
		}
	}
	return false
}

// PutPolicy is the policy of putting request, it defines the destination extent version of
// a certain size object.
//
// [Min, Max): Version-PreferDisk
// Min & Max are using grain size 4KB.
// e.g.
// [0, 1): 1 means object >= 0B && < 4KB will be put into version 1 extent.
type PutPolicy struct {
	Min     uint32 `toml:"min"`
	Max     uint32 `toml:"max"`
	Version uint32 `toml:"version"`

	// var DiskType_name = map[int32]string{
	// 0: "Disk_NVMe",
	// 1: "Disk_Optane",
	// 2: "Disk_SATA",
	// 3: "Disk_Unknown",
	PreferDisk string `toml:"prefer_disk"`

	// It's the code of prefer_disk string.
	PreferDiskCode uint32
}

var (
	// DefaultGroupAttr is the default put policy when there is no user-defined put policy could satisfy.
	DefaultGroupAttr = MakeGroupAttr(uint32(settings.ExtV1), uint32(metapb.DiskType_Disk_SATA))

	v1nvmeAttr = MakeGroupAttr(uint32(settings.ExtV1), uint32(metapb.DiskType_Disk_NVMe))
)

type PutPolicies []PutPolicy

// GetGroupAttr get prefer group attr by put policies.
func (pp PutPolicies) GetGroupAttr(objSize uint64) uint64 {

	grains := uint32(objSize / uid.GrainSize)
	for _, p := range pp { // Here ignore illegal(dup) policies.
		if grains >= p.Min && grains < p.Max {
			return MakeGroupAttr(p.Version, uint32(metapb.DiskType_value[p.PreferDisk]))
		}
	}

	return DefaultGroupAttr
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
