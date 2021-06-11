package filter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// ExtVersionFilter is used to determine whether a instance can be selected as the
// source or target of the schedule based on the supported extent versions in this instance.
type ExtVersionFilter struct {
	Exp   uint32
	ZBufs *metapb.InsZBuf
}

// Target returns true when the disk can be selected as the schedule
// target.
func (f *ExtVersionFilter) Target(disk *metapb.Disk) bool {

	if zbuf, ok := f.ZBufs.GetZbufs()[disk.GetInstanceId()]; ok {
		for _, ver := range zbuf.GetSupportedVersions() {
			if ver == f.Exp {
				return true
			}
		}
	}

	return false
}
