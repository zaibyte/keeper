package core

import (
	"math"

	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type DisksInfo struct {
	disks map[uint32]*DiskInfo
}

type DiskInfo struct {
	InstanceID uint32 // For getting instance which disk belong to directly.
	metapb.Disk
}

// IsLowSpace checks if the disk is lack of space.
func (d *DiskInfo) IsLowSpace(lowSpaceRatio float64) bool {
	return d.AvailRatio() < 1-lowSpaceRatio
}

func (d *DiskInfo) AvailRatio() float64 {
	if d.GetSize_() == 0 {
		return 0
	}
	avail := d.GetSize_() - d.GetUsed()
	return float64(avail) / float64(d.GetSize_())
}

func (d *DiskInfo) IsTombstone() bool {
	return d.State == metapb.DiskState_Disk_Tombstone
}

func (d *DiskInfo) IsBroken() bool {
	return d.State == metapb.DiskState_Disk_Broken
}

func (d *DiskInfo) IsFull() bool {
	return d.State == metapb.DiskState_Disk_Full
}

func (d *DiskInfo) IsOffline() bool {
	return d.State == metapb.DiskState_Disk_Offline
}

// GetIsolationValue gets isolation level value.
// Return instanceID or diskID.
func (d *DiskInfo) GetIsolationValue(key string) uint32 {
	switch key {
	case config.IsolationDisk:
		return d.GetId()
	default:
		return d.InstanceID
	}
}

const (
	mb = 1 << 20 // megabyte
	// Because in Tesamc, most of the objects' sizes are large, the on-disk index snapshot won't that big,
	// and the write operations won't be frequent, so the storage overhead is low, compare to the size taken
	// by extent, that could be ignored.
	defaultAmplification = 1
	maxScore             = 1024 * 1024 * 1024
	minWeight            = 1e-6
)

// SpaceScore returns the disk's space score.
func (d *DiskInfo) SpaceScore(highSpaceRatio, lowSpaceRatio float64, delta int64) float64 {
	var score float64
	var amplification float64 = defaultAmplification
	available := float64(d.GetSize_()-d.GetUsed()) / mb
	used := float64(d.GetUsed()) / mb
	capacity := float64(d.GetSize_()) / mb

	// highSpaceBound is the lower bound of the high space stage.
	highSpaceBound := (1 - highSpaceRatio) * capacity
	// lowSpaceBound is the upper bound of the low space stage.
	lowSpaceBound := (1 - lowSpaceRatio) * capacity
	if available-float64(delta)/amplification >= highSpaceBound {
		score = float64(delta) + used
	} else if available-float64(delta)/amplification <= lowSpaceBound {
		score = maxScore - (available - float64(delta)/amplification)
	} else {
		// to make the score function continuous, we use linear function y = k * x + b as transition period
		// from above we know that there are two points must on the function image
		// note that it is possible that other irrelative files occupy a lot of storage, so capacity == available + used + irrelative
		// and we regarded irrelative as a fixed value.
		// Then amp = size / used = size / (capacity - irrelative - available)
		//
		// When available == highSpaceBound,
		// we can conclude that size = (capacity - irrelative - highSpaceBound) * amp = (used + available - highSpaceBound) * amp
		// Similarly, when available == lowSpaceBound,
		// we can conclude that size = (capacity - irrelative - lowSpaceBound) * amp = (used + available - lowSpaceBound) * amp
		// These are the two fixed points' x-coordinates, and y-coordinates which can be easily obtained from the above two functions.
		x1, y1 := (used+available-highSpaceBound)*amplification, (used+available-highSpaceBound)*amplification
		x2, y2 := (used+available-lowSpaceBound)*amplification, maxScore-lowSpaceBound

		k := (y2 - y1) / (x2 - x1)
		b := y1 - k*x1
		score = k*(float64(delta)+used) + b
	}

	return score / math.Max(d.GetWeight(), minWeight)
}

func UpdateDiskState(disk *metapb.Disk, newState metapb.DiskState) (ok bool, oldState metapb.DiskState) {
	oldState = disk.GetState()

	if oldState == newState {
		return true, oldState
	}

	switch oldState {
	case metapb.DiskState_Disk_Tombstone:
		return false, oldState
	case metapb.DiskState_Disk_Broken:
		return false, oldState
	case metapb.DiskState_Disk_Offline:
		if newState == metapb.DiskState_Disk_Tombstone {
			disk.State = newState
			return true, oldState
		}
		return false, oldState
	default:

	}

	disk.State = newState

	return true, oldState
}
