package filter

import (
	"g.tesamc.com/IT/zaipkg/zbufutil"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// ZBufStateFilter is used to determine whether a zBuf can be selected as the
// source or target of the schedule based on the zBuf's state.
type ZBufStateFilter struct {
	// Reason is used to distinguish the reason of zBuf state filter
	Reason string

	ZBufs *metapb.InsZBuf
}

// conditionFuncZBuf defines condition to determine a zBuf should be selected.
// It should consider if the filter allows temporary states.
type conditionFuncZBuf func(*metapb.ZBuf) bool

func (f *ZBufStateFilter) isTombstone(zBuf *metapb.ZBuf) bool {
	f.Reason = "tombstone"
	return (*zbufutil.SyncMeta)(zBuf).IsTombstone()
}

func (f *ZBufStateFilter) isDown(zBuf *metapb.ZBuf) bool {
	f.Reason = "broken"
	return (*zbufutil.SyncMeta)(zBuf).IsDown()
}

func (f *ZBufStateFilter) isOffline(zBuf *metapb.ZBuf) bool {
	f.Reason = "offline"
	return (*zbufutil.SyncMeta)(zBuf).IsOffline()
}

func (f *ZBufStateFilter) isDisconnected(zBuf *metapb.ZBuf) bool {
	f.Reason = "full"
	return (*zbufutil.SyncMeta)(zBuf).IsDisconnected()
}

func (f *ZBufStateFilter) isUnhealthy(zBuf *metapb.ZBuf) bool {
	var funcs []conditionFuncZBuf

	funcs = []conditionFuncZBuf{f.isTombstone, f.isDown, f.isOffline, f.isDisconnected}

	for _, cf := range funcs {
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

	if f.isUnhealthy(zBuf) {
		return false
	}
	return true
}
