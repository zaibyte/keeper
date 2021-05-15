package filter

import "g.tesamc.com/IT/keeper/server/core"

type diskThresholdFilter struct {
	lowSpaceRatio float64
}

// NewDiskThresholdFilter creates a Filter that filters all disks that are almost full.
func NewDiskThresholdFilter(lowSpaceRatio float64) Filter {
	return &diskThresholdFilter{lowSpaceRatio: lowSpaceRatio}
}

func (f *diskThresholdFilter) Target(disk *core.DiskInfo) bool {
	return !disk.IsLowSpace(f.lowSpaceRatio)
}
