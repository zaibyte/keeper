package core

import (
	"g.tesamc.com/IT/zaipkg/vdisk"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/gogo/protobuf/proto"
)

// UpdateZBuf updates old zbuf state & its disks' states by new one.
// Call it before changing zbuf in statemachine, avoiding polluting zbuf meta,
// because the inconsistency may happen between zbuf server & keeper's stm.
// The final states will be updated in both of old & new one.
//
// UpdateZbuf will only updates the elements which new one has.
// If doesn't have, elements in old one will be copied into new one.
func UpdateZBuf(old *metapb.ZBuf, newZ *metapb.ZBuf) {
	UpdateZBufState(old, newZ.GetState())
	newZ.State = old.GetState()

	for id, disk := range old.GetDisks() {
		ndisk, ok := newZ.GetDisks()[id]
		// Remain "disappeared" disk until we send to remove order to STM.
		// It may caused by file system silent data corruption, we could find it by I/O soon or later.
		if !ok {
			newZ.GetDisks()[id] = proto.Clone(disk).(*metapb.Disk)
			continue
		}

		(*vdisk.SyncMeta)(disk).SetState(ndisk.GetState())
		ndisk.State = disk.GetState()
	}

	// Other elements must be existed in new one.
	if newZ.GetSupportedVersions() == nil {
		copy(newZ.SupportedVersions, old.SupportedVersions)
	}
}

func UpdateZBufState(zbuf *metapb.ZBuf, newState metapb.ZBufState) (ok bool, oldState metapb.ZBufState) {
	oldState = zbuf.GetState()

	if oldState == newState {
		return true, oldState
	}

	switch oldState {
	case metapb.ZBufState_ZBuf_Tombstone:
		return false, oldState
	case metapb.ZBufState_ZBuf_Offline:
		if newState == metapb.ZBufState_ZBuf_Tombstone {
			zbuf.State = newState
			return true, oldState
		}
		return false, oldState
	default:

	}

	zbuf.State = newState

	return true, oldState
}
