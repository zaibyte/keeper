package filter

import (
	"fmt"

	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zproto/pkg/metapb"
)

type isolationFilter struct {
	isolationLabels []string
	constraintSet   [][]string
}

type DiskLocation struct {
	DiskID     string
	InstanceID string
}

// NewIsolationFilter creates a filter that filters out disks with isolationLevel
// For example, a group has 3 replicas in d1, d2 and d3 individually.
// With isolationLevel = disk, if the d1 is down, we need to filter out d2 and d3
// because these two disks already have one of the group's replicas on them.
// We need to choose a disk on d1 or d4 to place the new replica to meet the isolationLevel explicitly and forcibly.
func NewIsolationFilter(levels []string, disks []DiskLocation) Filter {

	if len(levels) == 0 {
		return &NopFilter{}
	}

	f := &isolationFilter{
		isolationLabels: levels,
		constraintSet:   make([][]string, 0),
	}

	// Collect all constraints for given isolationLabels
	for _, disk := range disks {
		constraintList := make([]string, 0)
		for _, l := range levels {
			constraintList = append(constraintList, getIsolationValue(l, disk.DiskID, disk.InstanceID))
		}
		f.constraintSet = append(f.constraintSet, constraintList)
	}
	return f
}

func (f *isolationFilter) Target(disk *metapb.Disk) bool {

	// No isolation constraint to fit
	if len(f.constraintSet) <= 0 {
		return true
	}
	for _, constrainList := range f.constraintSet {
		match := true
		for idx, constraint := range constrainList {
			// Check every constraint in constrainList
			match = getIsolationValue(f.isolationLabels[idx], disk.Id, disk.InstanceId) == constraint && match
		}
		if len(constrainList) > 0 && match {
			return false
		}
	}
	return true
}

func getIsolationValue(label, diskID, instanceID string) string {
	switch label {
	case settings.IsolationInstance:
		return instanceID
	case settings.IsolationDisk:
		return diskID
	case settings.IsolationNone:
		return ""
	default:
		panic(fmt.Sprintf("illegal isolation level: %s", label))
	}
}
