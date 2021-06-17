package diskpicker

import (
	"g.tesamc.com/IT/keeper/pkg/diskpicker/filter"
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskPicker provides methods to pick disk for new extent.
type DiskPicker struct {
	disks           []*metapb.Disk
	zBufVers        []byte
	minDiskSpace    uint64
	isolationLevels []string
}

// New creates a new DiskPicker. zBufs should be got from Cluster.GetAllZBufs with ZBuf_Up state.
func New(zBufs []*metapb.ZBuf, minDiskSpace uint64, isolationLevels []string) *DiskPicker {

	disks := make([]*metapb.Disk, 0, 16*len(zBufs)) // Assume each instance has 16 disks is a good start.

	verExec := make([]byte, 4096) // 4096 is enough for 256 zBuf with 2 version. Enough for our env.

	off := 0
	for _, zBuf := range zBufs {

		if !(len(zBuf.GetSupportedVersions()) == 1 && uint16(zBuf.GetSupportedVersions()[0]) == settings.ExtV1) {
			n := filter.AddExtVerExce(zBuf.GetId(), zBuf.GetSupportedVersions(), verExec, off)
			off += n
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
		zBufVers:        verExec[:off],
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
func (r *DiskPicker) PickOne(extVersion uint16, diskType metapb.DiskType, coLocationDisks []*metapb.Disk, extraFilters ...filter.Filter) *metapb.Disk {

	fs := []filter.Filter{
		&filter.DiskTypeFilter{Exp: diskType},
		filter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		filter.NewDiskThresholdFilter(r.minDiskSpace),
		&filter.ExtVersionFilter{
			Exp:       extVersion,
			Exception: r.zBufVers,
		},
	}

	if len(extraFilters) > 0 {
		fs = append(fs, extraFilters...)
	}

	selected := filter.DiskPool.Get().([]*metapb.Disk)
	defer filter.DiskPool.Put(selected[:0])

	disk := filter.NewCandidates(r.disks).
		FilterTarget(selected, fs...).
		Sort(filter.DiskScoreComparer()). // TODO no need sort, just pick largest
		PickLast()                        // Score higher, the better.

	return disk
}

func (r *DiskPicker) PickOneFast(extVersion uint32, diskType metapb.DiskType, coLocationDisks []*metapb.Disk) *metapb.Disk {
	return nil
}
