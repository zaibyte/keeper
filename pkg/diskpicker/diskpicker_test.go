package diskpicker

import (
	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"testing"
)

func BenchmarkNew(b *testing.B) {

	// About
	// 100us: 256*16 disks.
	// 7us: 16*16 disks.
	zbuf := 256
	diskPerIns := 16

	zBufs := make([]*metapb.ZBuf, zbuf)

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
				Type:       dt,
			}
		}
		zBufs[i] = &metapb.ZBuf{
			State:             metapb.ZBufState_ZBuf_Up,
			Id:                insID,
			Address:           []string{"addr"},
			Disks:             disks,
			SupportedVersions: []uint32{uint32(settings.ExtV1)},
			LastHeartbeat:     0,
		}
	}

	for i := 0; i < b.N; i++ {
		_ = New(zBufs, 0, []string{settings.DefaultIsolationLevel})
	}
}

// Test PickOne perf with large disks set.
func BenchmarkDiskPicker_PickOneLarge(b *testing.B) {

	benchDiskPicker_PickOne(b, 256, 16, false)
}

// Test PickOne perf with middle disks set.
func BenchmarkDiskPicker_PickOneMid(b *testing.B) {
	benchDiskPicker_PickOne(b, 16, 16, false)
}

// Test PickOne perf with small disks set.
func BenchmarkDiskPicker_PickOneSmall(b *testing.B) {
	benchDiskPicker_PickOne(b, 3, 16, false)
}

// Test PickOne perf with large disks set.
func BenchmarkDiskPicker_PickOneLargeFast(b *testing.B) {

	benchDiskPicker_PickOne(b, 256, 16, true)
}

// Test PickOne perf with middle disks set.
func BenchmarkDiskPicker_PickOneMidFast(b *testing.B) {
	benchDiskPicker_PickOne(b, 16, 16, true)
}

// Test PickOne perf with small disks set.
func BenchmarkDiskPicker_PickOneSmallFast(b *testing.B) {
	benchDiskPicker_PickOne(b, 3, 16, true)
}

func benchDiskPicker_PickOne(b *testing.B, zbuf, diskPerIns int, isFast bool) {

	zBufs := make([]*metapb.ZBuf, zbuf)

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
				Type:       dt,
			}
		}
		zBufs[i] = &metapb.ZBuf{
			State:             metapb.ZBufState_ZBuf_Up,
			Id:                insID,
			Address:           []string{"addr"},
			Disks:             disks,
			SupportedVersions: []uint32{uint32(settings.ExtV1)},
			LastHeartbeat:     0,
		}
	}

	dp := New(zBufs, 0, []string{settings.DefaultIsolationLevel})

	b.ResetTimer()

	for j := 0; j < b.N; j++ {
		if !isFast {
			_ = dp.PickOne(settings.ExtV1, metapb.DiskType_Disk_NVMe, nil)
		} else {
			_ = dp.PickOneFast(metapb.DiskType_Disk_NVMe, nil)
		}
	}
}
