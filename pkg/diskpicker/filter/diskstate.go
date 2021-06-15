package filter

import (
	"g.tesamc.com/IT/zaipkg/vdisk"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskStateFilter is used to determine whether a disk can be selected as the
// source or target of the schedule based on the disk's state.
type DiskStateFilter struct {
	// Reason is used to distinguish the reason of disk state filter
	Reason string
}

// conditionFunc defines condition to determine a disk should be selected.
// It should consider if the filter allows temporary states.
type conditionFunc func(*metapb.Disk) bool

func (f *DiskStateFilter) isTombstone(disk *metapb.Disk) bool {
	f.Reason = "tombstone"
	return (*vdisk.SyncMeta)(disk).IsTombstone()
}

func (f *DiskStateFilter) isBroken(disk *metapb.Disk) bool {
	f.Reason = "broken"
	return (*vdisk.SyncMeta)(disk).IsBroken()
}

func (f *DiskStateFilter) isOffline(disk *metapb.Disk) bool {
	f.Reason = "offline"
	return (*vdisk.SyncMeta)(disk).IsOffline()
}

func (f *DiskStateFilter) isFull(disk *metapb.Disk) bool {
	f.Reason = "full"
	return (*vdisk.SyncMeta)(disk).IsFull()
}

func (f *DiskStateFilter) isUnhealthy(disk *metapb.Disk) bool {
	var funcs []conditionFunc

	funcs = []conditionFunc{f.isTombstone, f.isBroken, f.isOffline, f.isFull}

	for _, cf := range funcs {
		if cf(disk) {
			return true
		}
	}
	return false
}

// Target returns true when the disk can be selected as the schedule
// target.
func (f *DiskStateFilter) Target(disk *metapb.Disk) bool {

	if disk.GetState() == metapb.DiskState_Disk_ReadWrite {
		return true
	}

	return false
}
