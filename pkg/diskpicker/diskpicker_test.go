package diskpicker

import (
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"testing"
)

// Test PickOne perf with large disks set.
func BenchmarkDiskPicker_PickOneLarge(b *testing.B) {

	benchDiskPicker_PickOne(b, 256, 16)
}

// Test PickOne perf with middle disks set.
// we often PickOne with zbufs randomly picking up from state machine and the number of zbufs won't > 16.
func BenchmarkDiskPicker_PickOneMid(b *testing.B) {
	benchDiskPicker_PickOne(b, 16, 16)
}

// Test PickOne perf with small disks set.
func BenchmarkDiskPicker_PickOneSmall(b *testing.B) {
	benchDiskPicker_PickOne(b, 3, 16)
}

func benchDiskPicker_PickOne(b *testing.B, zbuf, diskPerIns int) {

	zBufs := make(map[string]*metapb.ZBuf)

	for i := 0; i < zbuf; i++ {
		insID := uid.GenRandInstanceID()

		disks := make(map[string]*metapb.Disk)
		for j := 0; j < diskPerIns; j++ {

			var dt metapb.DiskType
			if j < 4 {
				dt = metapb.DiskType_Disk_NVMe
			} else {
				dt = metapb.DiskType_Disk_SATA
			}

			diskID := uid.GenRandDiskID()
			disks[diskID] = &metapb.Disk{
				State:      metapb.DiskState_Disk_ReadWrite,
				Id:         diskID,
				Size_:      4096,
				InstanceId: insID,
				SN:         "",
				RackId:     "",
				Type:       dt,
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

	dp := New(zBufs, 0, []string{settings.DefaultIsolationLevel})

	b.ResetTimer()

	for j := 0; j < b.N; j++ {
		_ = dp.PickOne(uint32(settings.ExtV1), metapb.DiskType_Disk_NVMe, nil)
	}
}
