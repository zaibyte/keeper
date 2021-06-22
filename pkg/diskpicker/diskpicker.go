package diskpicker

import (
	"g.tesamc.com/IT/keeper/pkg/diskpicker/filter"
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/xmath/xrand"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskPicker provides methods to pick disk for new extent.
type DiskPicker struct {
	// NVMe & SATA will be the two disk types in production env,
	// they'll be init in the New process.
	disksNVMe []*metapb.Disk
	disksSATA []*metapb.Disk

	zBufVers        []byte
	isolationLevels []string

	minDiskSpace uint64
}

// New creates a new DiskPicker. zBufs should be got from Cluster.GetZBufs with ZBuf_Up state.
func New(zBufs []*metapb.ZBuf, minDiskSpace uint64, isolationLevels []string) *DiskPicker {

	nvme := make([]*metapb.Disk, 0, 4*len(zBufs))  // Assume each instance has 4 nvme disks is a good start.
	sata := make([]*metapb.Disk, 0, 12*len(zBufs)) // Assume each instance has 12 nvme disks is a good start.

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

			if !isAvailForExt(disk, minDiskSpace) {
				continue
			}

			if disk.GetType() == metapb.DiskType_Disk_NVMe {
				nvme = append(nvme, disk)
			} else {
				sata = append(sata, disk)
			}

		}
	}

	return &DiskPicker{
		disksNVMe:       nvme,
		disksSATA:       sata,
		zBufVers:        verExec[:off],
		isolationLevels: isolationLevels,
		minDiskSpace:    minDiskSpace,
	}
}

// isAvailForExt checks if the disk has enough space for making a new extent.
func isAvailForExt(d *metapb.Disk, minSpace uint64) bool {
	avail := d.Size_ - d.GetUsed()
	if avail < minSpace {
		return false
	}
	return true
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
		filter.NewIsolationFilter(r.isolationLevels, coLocationDisks),
		&filter.ExtVersionFilter{
			Exp:       extVersion,
			Exception: r.zBufVers,
		},
		// We still need to filter space, because we may use the same zBufs for picking up disk several rounds.
		filter.NewDiskThresholdFilter(r.minDiskSpace),
	}

	if len(extraFilters) > 0 {
		fs = append(fs, extraFilters...)
	}

	selected := filter.DiskPool.Get().([]*metapb.Disk)
	defer filter.DiskPool.Put(selected[:0])

	var disks []*metapb.Disk
	if diskType == metapb.DiskType_Disk_NVMe {
		disks = r.disksNVMe
	} else {
		disks = r.disksSATA
	}

	disk := filter.NewCandidates(disks).
		FilterTarget(selected, fs...).
		Sort(filter.DiskScoreComparer()). // TODO no need sort, just pick largest
		PickLast()                        // Score higher, the better.

	return disk
}

// PickOneFast picks up a disk in a fast way.
// We could only get extra benefit when we need use the same *DiskPicker to pick up disk round & round.
// & TODO I should review the paper (two random choices) for confirming it could work.
//
// It relies on two random choice algorithm's power & using default settings for speeding up filter:
// 1. The isolation level is instance.
// 2. Assume all instance support ext.v1 which is just what we need
func (r *DiskPicker) PickOneFast(diskType metapb.DiskType, coLocationDisks []*metapb.Disk) *metapb.Disk {

	var coInsID0, coInsID1 string

	if len(coLocationDisks) != 0 {
		coInsID0 = coLocationDisks[0].GetInstanceId()
		if len(coLocationDisks) > 1 { // 3 replicas.
			coInsID1 = coLocationDisks[1].GetInstanceId()
		}
	}

	var d0, d1 *metapb.Disk

	if diskType == metapb.DiskType_Disk_NVMe {
		for i := 0; i < len(r.disksNVMe); i++ {
			d0 = r.disksNVMe[xrand.Int63n(int64(len(r.disksNVMe)))]
			if !filter.IsAvailForExt(d0, r.minDiskSpace) {
				continue
			}
			insID := d0.GetInstanceId()
			if insID == coInsID0 || insID == coInsID1 {
				continue
			}
			break
		}
		for i := 0; i < len(r.disksNVMe); i++ {
			d1 = r.disksNVMe[xrand.Int63n(int64(len(r.disksNVMe)))]
			if !filter.IsAvailForExt(d0, r.minDiskSpace) {
				continue
			}
			insID := d1.GetInstanceId()
			if insID == coInsID0 || insID == coInsID1 {
				continue
			}
			break
		}
	}

	if d0 == nil || d1 == nil {
		return r.PickOne(settings.ExtV1, diskType, coLocationDisks)
	}

	if d0.GetId() == d1.GetId() {
		return r.PickOne(settings.ExtV1, diskType, coLocationDisks)
	}

	if filter.SpaceScore(d0) > filter.SpaceScore(d1) {
		return d0
	}

	return d1
}
