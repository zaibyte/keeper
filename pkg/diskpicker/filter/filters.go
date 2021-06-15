package filter

import (
	"sync"

	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// Filter is an interface to filter source and target disk.
type Filter interface {
	// Target return true if the disk can be used as a target disk.
	Target(disk *metapb.Disk) bool
}

// SelectTargetDisks selects disks that be selected as target disk from the list.
func SelectTargetDisks(disks, selected []*metapb.Disk, filters []Filter) {
	for _, s := range disks {
		for _, f := range filters {
			if f.Target(s) {
				selected = append(selected, s)
			}
		}
	}
}

var SelectedPool = &sync.Pool{New: func() interface{} {
	return make([]*metapb.Disk, 0, 4096*2) // Big enough.
}}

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
