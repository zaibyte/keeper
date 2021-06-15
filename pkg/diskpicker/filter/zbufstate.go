package filter

import (
	"g.tesamc.com/IT/zaipkg/zbufutil"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// ZBufStateFilter is used to determine whether a zBuf can be selected as the
// source or target of the schedule based on the zBuf's state.
type ZBufStateFilter struct {
	ZBufs *metapb.InsZBuf

	isUnhealthyFuncs []conditionFuncZBuf
}

func NewZBufStateFilter(zBufs *metapb.InsZBuf) *ZBufStateFilter {
	return &ZBufStateFilter{ZBufs: zBufs, isUnhealthyFuncs: []conditionFuncZBuf{isTombstone, isDown, isOffline, isDisconnected}}
}

// conditionFuncZBuf defines condition to determine a zBuf should be selected.
// It should consider if the filter allows temporary states.
type conditionFuncZBuf func(*metapb.ZBuf) bool

func isTombstone(zBuf *metapb.ZBuf) bool {
	return (*zbufutil.SyncMeta)(zBuf).IsTombstone()
}

func isDown(zBuf *metapb.ZBuf) bool {
	return (*zbufutil.SyncMeta)(zBuf).IsDown()
}

func isOffline(zBuf *metapb.ZBuf) bool {
	return (*zbufutil.SyncMeta)(zBuf).IsOffline()
}

func isDisconnected(zBuf *metapb.ZBuf) bool {
	return (*zbufutil.SyncMeta)(zBuf).IsDisconnected()
}

func (f *ZBufStateFilter) isUnhealthy(zBuf *metapb.ZBuf) bool {
	for _, cf := range f.isUnhealthyFuncs {
		if cf(zBuf) {
			return true
		}
	}
	return false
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
