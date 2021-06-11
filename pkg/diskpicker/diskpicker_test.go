package diskpicker

import (
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"testing"
)

func BenchmarkDiskPicker_PickOne(b *testing.B) {

	zBufs := make([]*metapb.ZBuf, 256)
	for i := range zBufs {
		disks := make(map[string]*metapb.Disk)
		for j := 0; j < 16; j++ {
			disks[uid.GenRandDiskID()] = &metapb.Disk{
				State:                0,
				Id:                   "",
				Size_:                0,
				Used:                 0,
				Type:                 0,
				InstanceId:           "",
				SN:                   "",
				RackId:               "",
				XXX_NoUnkeyedLiteral: struct{}{},
				XXX_unrecognized:     nil,
				XXX_sizecache:        0,
			}
		}
		zBufs[i] = &metapb.ZBuf{
			State: metapb.ZBufState_ZBuf_Up,
			Id:                   uid.GenRandInstanceID(),
			Address:              []string{"addr"},
			Disks: ,
			SupportedVersions:    nil,
			LastHeartbeat:        0,
			RackId:               "",
			XXX_NoUnkeyedLiteral: struct{}{},
			XXX_unrecognized:     nil,
			XXX_sizecache:        0,
		}
	}



	dp := New(disks, zBufs, 0, []string{settings.DefaultIsolationLevel})
}
