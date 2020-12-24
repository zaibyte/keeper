package filter

import (
	"g.tesamc.com/IT/keeper/server/core"
)

// DiskComparer compares 2 disks. Often used for DiskCandidates to
// sort candidate disks.
type DiskComparer func(a, b *core.DiskInfo) int

// RegionScoreComparer creates a DiskComparer to sort disk by disk space score.
func RegionScoreComparer(highSpaceRatio, lowSpaceRatio float64) DiskComparer {
	return func(a, b *core.DiskInfo) int {
		sa := a.SpaceScore(highSpaceRatio, lowSpaceRatio, 0)
		sb := b.SpaceScore(highSpaceRatio, lowSpaceRatio, 0)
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
