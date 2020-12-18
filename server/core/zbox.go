package core

// ZBox provides basic data member and interface for a Zai Box.
type ZBox struct {
	NextDiskID uint32 // NextDiskID is the next available disk id for a new disk.
	zbufs      *ZBufsInfo
	groups     *GroupsInfo
	jobs       *JobsInfo
}

func NewZBox() *ZBox {
	return &ZBox{
		NextDiskID: 0,
		zbufs:      NewZBufsInfo(),
		groups:     NewGroupsInfo(),
		jobs:       NewJobsInfo(),
	}
}
