package core

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"github.com/gogo/protobuf/proto"
)

// UpdateZBuf updates old zbuf state & its disks' states by new one.
// Call it before changing zbuf in statemachine, avoiding polluting zbuf meta,
// because the inconsistency may happen between zbuf server & keeper's stm.
// The final states will be updated in both of old & new one.
func UpdateZBuf(old *metapb.ZBuf, newZ *metapb.ZBuf) {
	UpdateZBufState(old, newZ.GetState())
	newZ.State = old.GetState()

	for id, disk := range old.GetDisks() {
		ndisk, ok := newZ.GetDisks()[id]
		if !ok { // Remain "disappeared" disk until we send to remove order to STM.
			newZ.GetDisks()[id] = proto.Clone(disk).(*metapb.Disk)
			continue
		}

		UpdateDiskState(disk, ndisk.GetState())
		ndisk.State = disk.GetState()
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
		return false, oldState
	default:

	}

	zbuf.State = newState

	return true, oldState
}

func UpdateDiskState(disk *metapb.Disk, newState metapb.DiskState) (ok bool, oldState metapb.DiskState) {
	oldState = disk.GetState()

	if oldState == newState {
		return true, oldState
	}

	switch oldState {
	case metapb.DiskState_Disk_Tombstone:
		return false, oldState
	case metapb.DiskState_Disk_Broken:
		return false, oldState
	case metapb.DiskState_Disk_Offline:
		return false, oldState
	default:

	}

	disk.State = newState

	return true, oldState
}

// UpdateExtentState updates extent state, return swap ok or not.
// groupSealed in return values indicates should the group which extent belongs to being set sealed.
func UpdateExtentState(extent *metapb.Extent, newState metapb.ExtentState) (ok, groupSealed bool, oldState metapb.ExtentState) {

	if newState != metapb.ExtentState_Extent_ReadWrite {
		groupSealed = true
	}

	oldState = extent.GetState()

	if oldState == newState {
		return true, groupSealed, oldState
	}

	switch oldState {
	case metapb.ExtentState_Extent_Broken:
		return false, groupSealed, oldState
	case metapb.ExtentState_Extent_Ghost:
		return false, groupSealed, oldState
	case metapb.ExtentState_Extent_Orphan:
		return false, groupSealed, oldState
	default:

	}

	extent.State = newState

	return true, groupSealed, oldState
}
