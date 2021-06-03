package diskfilter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type excludedFilter struct {
	targets map[string]struct{}
}

// NewExcludedFilter creates a Filter that filters all specified disks.
func NewExcludedFilter(targets map[string]struct{}) Filter {
	return &excludedFilter{
		targets: targets,
	}
}

func (f *excludedFilter) Target(disk *metapb.Disk) bool {
	_, ok := f.targets[disk.GetId()]
	return !ok
}
