package diskpicker

import (
	"g.tesamc.com/IT/keeper/pkg/diskpicker/diskfilter"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskPicker provides methods to pick disk for new extent.
type DiskPicker struct {
	disks           []*metapb.Disk
	zbufs           []*metapb.ZBuf
	minDiskSpace    uint64
	isolationLevels []string
}

// NewDiskPicker creates a new DiskPicker.
func NewDiskPicker(disks []*metapb.Disk, zbufs []*metapb.ZBuf, minDiskSpace uint64, isolationLevels []string) *DiskPicker {

	return &DiskPicker{
		disks:           disks,
		zbufs:           zbufs,
		minDiskSpace:    minDiskSpace,
		isolationLevels: isolationLevels,
	}
}

// PickOne returns the disk to add an extent.
// `coLocationDisks` are the disks used to compare location with target disk.
// `filters` is used to set up filters based on the context that calling this method.
//
// For example, to select a target disk to replace a group's extent, we can use
// the extent list with the extent removed as `coLocationDisks`.
// Meanwhile, we need to provide more constraints to ensure that the isolation
// level cannot be reduced after replacement.
func (r *DiskPicker) PickOne(extVersion uint32, diskType metapb.DiskType, coLocationDisks []*metapb.Disk, extraFilters ...diskfilter.Filter) *metapb.Disk {

	fs := []diskfilter.Filter{
		&diskfilter.DiskTypeFilter{Exp: diskType},
		diskfilter.NewDiskThresholdFilter(r.minDiskSpace),
		diskfilter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		&diskfilter.DiskStateFilter{},
		&diskfilter.ExtVersionFilter{Exp: extVersion, ZBufs: r.zbufs},
	}

	if len(extraFilters) > 0 {
		fs = append(fs, extraFilters...)
	}

	return diskfilter.NewCandidates(r.disks).
		FilterTarget(fs...).
		Sort(diskfilter.DiskScoreComparer()).
		PickLast() // Score higher, the better.
}
