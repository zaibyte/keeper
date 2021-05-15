package filter

import (
	"g.tesamc.com/IT/keeper/server/core"
)

type isolationFilter struct {
	isolationLabels []string
	constraintSet   [][]uint32
}

// NewIsolationFilter creates a filter that filters out disks with isolationLevel
// For example, a group has 3 replicas in d1, d2 and d3 individually.
// With isolationLevel = disk, if the d1 is down, we need to filter out d2 and d3
// because these two disks already have one of the group's replicas on them.
// We need to choose a disk on d1 or d4 to place the new replica to meet the isolationLevel explicitly and forcibly.
func NewIsolationFilter(levels []string, disks []*core.DiskInfo) Filter {

	if len(levels) == 0 {
		return &NopFilter{}
	}

	isolationFilter := &isolationFilter{
		isolationLabels: levels,
		constraintSet:   make([][]uint32, 0),
	}

	// Collect all constraints for given isolationLabels
	for _, disk := range disks {
		constraintList := make([]uint32, 0)
		for _, l := range levels {
			constraintList = append(constraintList, disk.GetIsolationValue(l))
		}
		isolationFilter.constraintSet = append(isolationFilter.constraintSet, constraintList)
	}
	return isolationFilter
}

func (f *isolationFilter) Target(disk *core.DiskInfo) bool {
	// No isolation constraint to fit
	if len(f.constraintSet) <= 0 {
		return true
	}
	for _, constrainList := range f.constraintSet {
		match := true
		for idx, constraint := range constrainList {
			// Check every constraint in constrainList
			match = disk.GetIsolationValue(f.isolationLabels[idx]) == constraint && match
		}
		if len(constrainList) > 0 && match {
			return false
		}
	}
	return true
}
