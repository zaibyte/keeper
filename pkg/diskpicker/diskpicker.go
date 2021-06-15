package diskpicker

import (
	"g.tesamc.com/IT/keeper/pkg/diskpicker/filter"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskPicker provides methods to pick disk for new extent.
type DiskPicker struct {
	disks           []*metapb.Disk
	zbufs           map[string]*metapb.ZBuf
	minDiskSpace    uint64
	isolationLevels []string
}

// New creates a new DiskPicker.
func New(zBufs map[string]*metapb.ZBuf, minDiskSpace uint64, isolationLevels []string) *DiskPicker {

	disks := make([]*metapb.Disk, 0, 16*len(zBufs)) // Assume each instance has 16 disks is a good start.

	for _, zBuf := range zBufs {

		if zBuf.GetState() != metapb.ZBufState_ZBuf_Up {
			delete(zBufs, zBuf.GetId())
			continue
		}

		for _, disk := range zBuf.GetDisks() {

			if disk.GetState() != metapb.DiskState_Disk_ReadWrite {
				continue
			}

			disks = append(disks, disk)
		}
	}

	return &DiskPicker{
		disks:           disks,
		zbufs:           zBufs,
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
func (r *DiskPicker) PickOne(extVersion uint32, diskType metapb.DiskType, coLocationDisks []*metapb.Disk, extraFilters ...filter.Filter) *metapb.Disk {

	for id, zBuf := range r.zbufs {
		supported := false
		for _, ver := range zBuf.GetSupportedVersions() {
			if ver == extVersion {
				supported = true
				continue
			}
		}
		if !supported {
			delete(r.zbufs, id)
		}
	}

	fs := []filter.Filter{
		&filter.DiskTypeFilter{Exp: diskType},
		filter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		filter.NewDiskThresholdFilter(r.minDiskSpace),
		// &filter.ExtVersionFilter{Exp: extVersion, ZBufs: r.zbufs},
	}

	if len(extraFilters) > 0 {
		fs = append(fs, extraFilters...)
	}

	selected := filter.SelectedPool.Get().([]*metapb.Disk)
	defer filter.SelectedPool.Put(selected[:0])

	disk := filter.NewCandidates(r.disks).
		FilterTarget(selected, fs...).
		Sort(filter.DiskScoreComparer()).
		PickLast() // Score higher, the better.

	return disk
}
