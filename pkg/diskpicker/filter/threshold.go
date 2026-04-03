package filter

import (
	"github.com/zaibyte/zproto/pkg/metapb"
)

type diskThresholdFilter struct {
	minSpace uint64
}

// NewDiskThresholdFilter creates a Filter that filters all disks that are almost full.
func NewDiskThresholdFilter(min uint64) Filter {
	return &diskThresholdFilter{minSpace: min}
}

func (f *diskThresholdFilter) Target(disk *metapb.Disk) bool {
	return IsAvailForExt(disk, f.minSpace)
}

// IsAvailForExt checks if the disk has enough space for making a new extent.
func IsAvailForExt(d *metapb.Disk, minSpace uint64) bool {
	avail := d.GetSize() - d.GetUsed()
	if avail < minSpace {
		return false
	}
	return true
}
