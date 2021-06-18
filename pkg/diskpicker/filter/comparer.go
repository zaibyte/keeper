package filter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskComparer compares 2 disks. Often used for Candidates to
// sort candidate disks.
type DiskComparer func(a, b *metapb.Disk) int

// DiskScoreComparer creates a DiskComparer to sort disk by disk space score.
func DiskScoreComparer() DiskComparer {
	return func(a, b *metapb.Disk) int {
		sa := SpaceScore(a)
		sb := SpaceScore(b)
		switch {
		case sa > sb:
			return 1
		case sa < sb:
			return -1
		default:
			return 0
		}
	}
}

// SpaceScore returns the disk's space score.
// The principle is quite simple:
// The more avail_ratio, the higher score.
//
// We'll only pick up the highest one in disk picking process,
// the mid-state is meaningless.
// And with the help of I/O scheduler (see xio for details), there is no need to
// implement a complex algorithm to get a score.
//
// And not like the OLTP database, we care the cost more but not latency, if the disk device has more capacity,
// we should use it more for saving TCO although it may increase the loading for this device.
func SpaceScore(d *metapb.Disk) float64 {

	return availRatio(d)
}

func availRatio(d *metapb.Disk) float64 {
	if d.Size_ == 0 {
		return 0
	}
	avail := d.Size_ - d.GetUsed()
	return float64(avail) / float64(d.Size_)
}
