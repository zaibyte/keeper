package scheduler

import (
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/keeper/server/scheduler/filter"
)

type ReplicaLocation struct {
	InstanceID uint32
	DiskID     uint32
}

// ReplicaStrategy collects some utilities to manipulate group peers.
type ReplicaStrategy struct {
	disks           []*core.DiskInfo
	highSpaceRatio  float64
	lowSpaceRatio   float64
	isolationLevels []string
}

func NewReplicasStrategy(disks []*core.DiskInfo, lowSpaceRatio, highSpaceRatio float64, isolationLevels []string) *ReplicaStrategy {

	return &ReplicaStrategy{
		disks:           disks,
		highSpaceRatio:  highSpaceRatio,
		lowSpaceRatio:   lowSpaceRatio,
		isolationLevels: isolationLevels,
	}
}

// SelectDiskToAdd returns the disk to add a replica(extent_ to a group.
// `coLocationDisks` are the disks used to compare location with target disk.
// `filters` is used to set up filters based on the context that calling this method.
//
// For example, to select a target disk to replace a group's extent, we can use
// the extent list with the extent removed as `coLocationDisks`.
// Meanwhile, we need to provide more constraints to ensure that the isolation
// level cannot be reduced after replacement.
func (r *ReplicaStrategy) SelectDiskToAdd(coLocationDisks []*core.DiskInfo, filters ...filter.Filter) *core.DiskInfo {

	fs := []filter.Filter{
		filter.NewDiskThresholdFilter(r.lowSpaceRatio),
		filter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		&filter.DiskStateFilter{},
	}

	if len(filters) > 0 {
		fs = append(fs, filters...)
	}

	return filter.NewCandidates(r.disks).
		FilterTarget(fs...).
		Sort(filter.DiskScoreComparer(r.highSpaceRatio, r.lowSpaceRatio)). // less region score is better
		PickFirst()
}
