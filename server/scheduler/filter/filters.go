package filter

import (
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/zaipkg/slice"
)

// Filter is an interface to filter source and target disk.
type Filter interface {
	// Return true if the disk can be used as a target disk.
	Target(disk *core.DiskInfo) bool
}

// SelectTargetDisks selects disks that be selected as target disk from the list.
func SelectTargetDisks(disks []*core.DiskInfo, filters []Filter) []*core.DiskInfo {
	return filterDisksBy(disks, func(s *core.DiskInfo) bool {
		return slice.AllOf(filters, func(i int) bool {
			if !filters[i].Target(s) {
				return false
			}
			return true
		})
	})
}

func filterDisksBy(disks []*core.DiskInfo, keepPred func(*core.DiskInfo) bool) (selected []*core.DiskInfo) {
	for _, s := range disks {
		if keepPred(s) {
			selected = append(selected, s)
		}
	}
	return
}

// Target checks if disk can pass all Filters as target disk.
func Target(disk *core.DiskInfo, filters []Filter) bool {
	for _, filter := range filters {
		if !filter.Target(disk) {
			return false
		}
	}
	return true
}

type NopFilter struct {
}

func (n *NopFilter) Target(disk *core.DiskInfo) bool {
	return true
}
