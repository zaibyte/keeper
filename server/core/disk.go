package core

import (
	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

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
