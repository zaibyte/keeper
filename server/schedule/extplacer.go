package schedule

type ExtPlace struct {
	InstanceID uint32
	DiskID     uint32
}

// ExtPlacer gets next avail extent place for a group.
type ExtPlacer interface {
	GetNext(localLabel string, last []ExtPlace, allDisks map[uint32][]uint32) ExtPlace
}
