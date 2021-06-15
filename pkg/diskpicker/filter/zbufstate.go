package filter

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// ZBufStateFilter is used to determine whether a zBuf can be selected as the
// source or target of the schedule based on the zBuf's state.
type ZBufStateFilter struct {
	ZBufs *metapb.InsZBuf
}

func NewZBufStateFilter(zBufs *metapb.InsZBuf) *ZBufStateFilter {
	return &ZBufStateFilter{ZBufs: zBufs}
}

// Target returns true when the zBuf can be selected as the schedule
// target.
func (f *ZBufStateFilter) Target(disk *metapb.Disk) bool {

	insID := disk.GetInstanceId()
	zBuf, ok := f.ZBufs.GetZbufs()[insID]
	if !ok {
		return false
	}

	if zBuf.GetState() == metapb.ZBufState_ZBuf_Up {
		return true
	}

	return false
}
