package diskpicker

import (
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"testing"
)

func BenchmarkDiskPicker_PickOne(b *testing.B) {

	zBufs := make(map[string]*metapb.ZBuf)

	for i := 0; i < 256; i++ {
		insID := uid.GenRandInstanceID()

		disks := make(map[string]*metapb.Disk)
		for j := 0; j < 16; j++ {
			diskID := uid.GenRandDiskID()
			disks[diskID] = &metapb.Disk{
				State:      metapb.DiskState_Disk_ReadWrite,
				Id:         diskID,
				Size_:      4096,
				InstanceId: insID,
				SN:         "",
				RackId:     "",
				Type:       metapb.DiskType_Disk_NVMe,
			}
		}
		zBufs[insID] = &metapb.ZBuf{
			State:             metapb.ZBufState_ZBuf_Up,
			Id:                insID,
			Address:           []string{"addr"},
			Disks:             disks,
			SupportedVersions: []uint32{uint32(settings.ExtV1)},
			LastHeartbeat:     0,
			RackId:            "",
		}
	}

	insZbufs := &metapb.InsZBuf{Zbufs: zBufs}

	dp := New(insZbufs, 0, []string{settings.DefaultIsolationLevel})

	for i := 0; i < b.N; i++ {
		_ = dp.PickOne(uint32(settings.ExtV1), metapb.DiskType_Disk_NVMe, nil)
	}
}
