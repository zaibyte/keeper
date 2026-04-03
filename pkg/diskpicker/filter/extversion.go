package filter

import (
	"bytes"
	"encoding/binary"

	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zproto/pkg/metapb"
)

// ExtVersionFilter is used to determine whether a instance can be selected as the
// source or target of the schedule based on the supported extent versions in this instance.
type ExtVersionFilter struct {
	Exp uint16
	// Exception records machine_number:supported_version_count,versions pairs for
	// machines which supported_version is not just ext.v1.
	Exception []byte // The benefit of bytes is that we could speed up a lot when there won't many machines.
}

// AddExtVerExce adds extent_version exceptions into buf.
func AddExtVerExce(insID string, extVersion []uint32, buf []byte, off int) int {

	mn := uid.GetMachineFromInstanceID(insID) // machine_number is enough inside a keeper cluster.
	copy(buf[off:], mn)

	buf[off+4] = uint8(len(extVersion)) // Single instance won't have more than 255 extent versions. That would be ridiculous.

	for i, ver := range extVersion {
		binary.LittleEndian.PutUint16(buf[off+4+1+2*i:], uint16(ver))
	}
	return 4 + 1 + len(extVersion)*2
}

// Target returns true when the disk can be selected as the schedule target.
func (f *ExtVersionFilter) Target(disk *metapb.Disk) bool {

	if f.Exception == nil || len(f.Exception) == 0 {
		return true // There is no exception.
	}

	expMn := uid.GetMachineFromInstanceID(disk.GetInstanceId())

	var off int
	for off < len(f.Exception) {
		mn := f.Exception[off : off+4]
		cnt := int(f.Exception[off+4])
		if !bytes.Equal(mn, expMn) {
			off += 4 + 1 + 2*cnt
			continue
		}

		for i := 0; i < cnt; i++ {
			ver := binary.LittleEndian.Uint16(f.Exception[off+4+1+2*i:])
			if ver == f.Exp {
				return true
			}
		}
		return false
	}

	return false
}
