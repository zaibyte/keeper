package filter

import (
	"bytes"
	"encoding/binary"

	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zaipkg/xstrconv"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// ExtVersionFilter is used to determine whether a instance can be selected as the
// source or target of the schedule based on the supported extent versions in this instance.
type ExtVersionFilter struct {
	Exp      uint16
	ZBufExts []byte
}

func PutZBufExt(insID string, extVersion []uint32, buf []byte, off int) int {

	mn := xstrconv.ToBytes(uid.GetMachineFromInstanceID(insID)) // machine_number is enough inside a keeper cluster.
	copy(buf[off:], mn)

	buf[off+4] = uint8(len(extVersion)) // Single instance won't have more than 255 extent versions. That would be ridiculous.

	for i, ver := range extVersion {
		binary.LittleEndian.PutUint16(buf[off+4+1+2*i:], uint16(ver))
	}
	return 4 + 1 + len(extVersion)*2
}

// Target returns true when the disk can be selected as the schedule target.
func (f *ExtVersionFilter) Target(disk *metapb.Disk) bool {

	expMn := xstrconv.ToBytes(uid.GetMachineFromInstanceID(disk.GetInstanceId()))

	var off int
	for off < len(f.ZBufExts) {
		mn := f.ZBufExts[off : off+4]
		cnt := int(f.ZBufExts[off+4])
		if !bytes.Equal(mn, expMn) {
			off += 4 + 1 + 2*cnt
			continue
		}

		for i := 0; i < cnt; i++ {
			ver := binary.LittleEndian.Uint16(f.ZBufExts[off+4+1+2*i:])
			if ver == f.Exp {
				return true
			}

			return false
		}
	}

	return false
}
