package diskfilter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskTypeFilter is used to determine whether a disk can be selected as the
// source or target of the schedule based on the disk's type.
type DiskTypeFilter struct {
	Exp metapb.DiskType
}

// Target returns true when the disk can be selected as the schedule
// target.
func (f *DiskTypeFilter) Target(disk *metapb.Disk) bool {
	if disk.GetType() != f.Exp {
		return false
	}
	return true
}
