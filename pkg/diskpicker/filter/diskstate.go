package filter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskStateFilter is used to determine whether a disk can be selected as the
// source or target of the schedule based on the disk's state.
type DiskStateFilter struct{}

// Target returns true when the disk can be selected as the schedule
// target.
func (f *DiskStateFilter) Target(disk *metapb.Disk) bool {

	if disk.GetState() == metapb.DiskState_Disk_ReadWrite {
		return true
	}

	return false
}
