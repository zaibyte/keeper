package filter

import (
	"g.tesamc.com/IT/zaipkg/slice"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// Filter is an interface to filter source and target disk.
type Filter interface {
	// Target return true if the disk can be used as a target disk.
	Target(disk *metapb.Disk) bool
}

// SelectTargetDisks selects disks that be selected as target disk from the list.
func SelectTargetDisks(disks []*metapb.Disk, filters []Filter) []*metapb.Disk {
	return filterDisksBy(disks, func(s *metapb.Disk) bool {
		return slice.AllOf(filters, func(i int) bool {
			if !filters[i].Target(s) {
				return false
			}
			return true
		})
	})
}

func filterDisksBy(disks []*metapb.Disk, keepPred func(*metapb.Disk) bool) (selected []*metapb.Disk) {

	selected = make([]*metapb.Disk, 0, 4096) // Big enough avoiding malloc.

	for _, s := range disks {
		if keepPred(s) {
			selected = append(selected, s)
		}
	}
	return
}

// Target checks if disk can pass all Filters as target disk.
func Target(disk *metapb.Disk, filters []Filter) bool {
	for _, filter := range filters {
		if !filter.Target(disk) {
			return false
		}
	}
	return true
}

type NopFilter struct {
}

func (n *NopFilter) Target(disk *metapb.Disk) bool {
	return true
}
