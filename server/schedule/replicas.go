package schedule

import (
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/keeper/server/schedule/filter"
)

type ReplicaLocation struct {
	InstanceID uint32
	DiskID     uint32
}

// ReplicaStrategy collects some utilities to manipulate group peers.
type ReplicaStrategy struct {
	disks           []*core.DiskInfo
	diskIDs         map[uint32]struct{}
	highSpaceRatio  float64
	lowSpaceRatio   float64
	isolationLevels []string
}

func NewReplicasStrategy(disks []*core.DiskInfo, lowSpaceRatio, highSpaceRatio float64, isolationLevels []string) *ReplicaStrategy {

	diskIDs := make(map[uint32]struct{}, len(disks))
	for _, disk := range disks {
		diskIDs[disk.GetId()] = struct{}{}
	}

	return &ReplicaStrategy{disks: disks, diskIDs: diskIDs,
		highSpaceRatio:  highSpaceRatio,
		lowSpaceRatio:   lowSpaceRatio,
		isolationLevels: isolationLevels}
}

// SelectDiskToAdd returns the disk to add a replica to a group.
// `coLocationDisks` are the disks used to compare location with target disk.
// `filters` is used to set up filters based on the context that calling this method.
//
// For example, to select a target disk to replace a group's extent, we can use
// the extent list with the extent removed as `coLocationDisks`.
// Meanwhile, we need to provide more constraints to ensure that the isolation
// level cannot be reduced after replacement.
func (r *ReplicaStrategy) SelectDiskToAdd(coLocationDisks []*core.DiskInfo, filters ...filter.Filter) *core.DiskInfo {

	fs := []filter.Filter{
		filter.NewExcludedFilter(r.diskIDs),
		filter.NewDiskThresholdFilter(r.lowSpaceRatio),
		filter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		&filter.DiskStateFilter{},
	}

	return filter.NewCandidates(r.disks).
		FilterTarget(fs...).
		Sort(filter.DiskScoreComparer(r.highSpaceRatio, r.lowSpaceRatio)). // less region score is better
		PickFirst()
}

// SelectStoreToReplace returns a store to replace oldStore. The location
// placement after scheduling should be not worse than original.
func (r *ReplicaStrategy) SelectDiskToReplace() {

}

// SelectStoreToImprove returns a store to replace oldStore. The location
// placement after scheduling should be better than original.
func (r *ReplicaStrategy) SelectDiskToImprove() {

}
