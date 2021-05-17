package filter

import (
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskTypeFilter is used to determine whether a disk can be selected as the
// source or target of the schedule based on the disk's type.
type DiskTypeFilter struct {
	Exp metapb.DiskType
}

// Target returns true when the disk can be selected as the schedule
// target.
func (f *DiskTypeFilter) Target(disk *core.DiskInfo) bool {
	if disk.GetType() != f.Exp {
		return false
	}
	return true
}
