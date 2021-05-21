package filter

import (
	"g.tesamc.com/IT/zaipkg/vdisk"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// DiskComparer compares 2 disks. Often used for DiskCandidates to
// sort candidate disks.
type DiskComparer func(a, b *metapb.Disk) int

// DiskScoreComparer creates a DiskComparer to sort disk by disk space score.
func DiskScoreComparer(highSpaceRatio, lowSpaceRatio float64) DiskComparer {
	return func(a, b *metapb.Disk) int {
		sa := (*vdisk.SyncMeta)(a).SpaceScore(highSpaceRatio, lowSpaceRatio, 0)
		sb := (*vdisk.SyncMeta)(b).SpaceScore(highSpaceRatio, lowSpaceRatio, 0)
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
