package filter

import "g.tesamc.com/IT/keeper/server/core"

type excludedFilter struct {
	targets map[uint32]struct{}
}

// NewExcludedFilter creates a Filter that filters all specified disks.
func NewExcludedFilter(targets map[uint32]struct{}) Filter {
	return &excludedFilter{
		targets: targets,
	}
}

func (f *excludedFilter) Target(disk *core.DiskInfo) bool {
	_, ok := f.targets[disk.GetId()]
	return !ok
}
