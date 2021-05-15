package filter

import (
	"g.tesamc.com/IT/keeper/server/core"
)

// DiskStateFilter is used to determine whether a disk can be selected as the
// source or target of the schedule based on the disk's state.
type DiskStateFilter struct {
	// Reason is used to distinguish the reason of disk state filter
	Reason string
}

// conditionFunc defines condition to determine a disk should be selected.
// It should consider if the filter allows temporary states.
type conditionFunc func(*core.DiskInfo) bool

func (f *DiskStateFilter) isTombstone(disk *core.DiskInfo) bool {
	f.Reason = "tombstone"
	return disk.IsTombstone()
}

func (f *DiskStateFilter) isBroken(disk *core.DiskInfo) bool {
	f.Reason = "broken"
	return disk.IsBroken()
}

func (f *DiskStateFilter) isOffline(disk *core.DiskInfo) bool {
	f.Reason = "offline"
	return disk.IsOffline()
}

func (f *DiskStateFilter) isFull(disk *core.DiskInfo) bool {
	f.Reason = "full"
	return disk.IsFull()
}

func (f *DiskStateFilter) anyConditionMatch(disk *core.DiskInfo) bool {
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
func (f *DiskStateFilter) Target(disk *core.DiskInfo) bool {
	if f.anyConditionMatch(disk) {
		return false
	}
	return true
}
