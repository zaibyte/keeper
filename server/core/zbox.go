package core

import (
	"sync/atomic"
)

// ZBox provides basic data member and interface for a Zai Box.
type ZBox struct {
	boxID      uint32
	nextDiskID uint32
	zbufs      *ZBufsInfo
	groups     *GroupsInfo
	jobs       *JobsInfo
}

func NewZBox() *ZBox {
	return &ZBox{
		nextDiskID: 0,
		zbufs:      NewZBufsInfo(),
		groups:     NewGroupsInfo(),
		jobs:       NewJobsInfo(),
	}
}

// NextDiskID returns the available disk if for a new disk.
func (z *ZBox) NextDiskID() uint32 {
	return atomic.AddUint32(&z.nextDiskID, 1)
}
