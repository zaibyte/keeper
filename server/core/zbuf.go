package core

import (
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
		if !ok { // Remain "disappeared" disk until we send to remove order to STM.
			newZ.GetDisks()[id] = proto.Clone(disk).(*metapb.Disk)
			continue
		}

		UpdateDiskState(disk, ndisk.GetState())
		ndisk.State = disk.GetState()
	}

	// Other elements must be existed in new one.
	if newZ.GetSupportedVersions() == nil {
		copy(newZ.SupportedVersions, old.SupportedVersions)
	}
}
