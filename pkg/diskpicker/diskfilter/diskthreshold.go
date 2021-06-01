package diskfilter

import (
	"g.tesamc.com/IT/zaipkg/vdisk"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type diskThresholdFilter struct {
	minSpace uint64
}

// NewDiskThresholdFilter creates a Filter that filters all disks that are almost full.
func NewDiskThresholdFilter(min uint64) Filter {
	return &diskThresholdFilter{minSpace: min}
}

func (f *diskThresholdFilter) Target(disk *metapb.Disk) bool {
	return !(*vdisk.SyncMeta)(disk).IsAvailForExt(f.minSpace)
}
