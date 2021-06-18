package diskpicker

import (
	"fmt"
	"testing"

	"g.tesamc.com/IT/zaipkg/config/settings"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"gonum.org/v1/gonum/stat"
)

func TestLoadBalancePickOne(t *testing.T) {
	testLoadBalancePickOne(t, false)
}

func TestLoadBalancePickOneFast(t *testing.T) {
	testLoadBalancePickOne(t, true)
}

func testLoadBalancePickOne(t *testing.T, isFast bool) {
	zbuf := 128
	diskPerIns := 16
	dSize := 100

	zBufs := make([]*metapb.ZBuf, zbuf)

	for i := 0; i < zbuf; i++ {
		insID := uid.GenRandInstanceID()

		disks := make(map[string]*metapb.Disk)
		for j := 0; j < diskPerIns; j++ {

			dt := metapb.DiskType_Disk_NVMe

			diskID := uid.GenRandDiskID()
			disks[diskID] = &metapb.Disk{
				State:      metapb.DiskState_Disk_ReadWrite,
				Id:         diskID,
				Size_:      uint64(dSize),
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

	dp := New(zBufs, 4, []string{settings.DefaultIsolationLevel})

	cnt := int(float64(zbuf) * float64(diskPerIns) * float64(dSize) / 3 * 0.1)

	for i := 1; i < 10; i += 1 {

		rate := 0.1 * float64(i)
		for j := 0; j < cnt; j++ {
			if isFast {
				pd := dp.PickOneFast(metapb.DiskType_Disk_NVMe, nil)
				if pd != nil {
					pd.Used += 3
				}
			} else {
				pd := dp.PickOne(settings.ExtV1, metapb.DiskType_Disk_NVMe, nil)
				if pd != nil {
					pd.Used += 3
				}
			}
		}

		useds := make([]float64, 0, zbuf*diskPerIns)

		for _, zBuf := range zBufs {
			for _, zd := range zBuf.Disks {
				useds = append(useds, float64(zd.GetUsed()))
			}
		}

		fmt.Println(fmt.Sprintf("used_percent: %.2f, exp_used: %.2f", rate, float64(cnt)*float64(i)*3/float64(zbuf*diskPerIns)))
		fmt.Println(fmt.Sprintf("std_dev: %.2f", stat.StdDev(useds, nil)))
		v, c := stat.Mode(useds, nil)
		fmt.Println(fmt.Sprintf("mode, val: %.2f, cnt: %.2f", v, c))
		fmt.Println(fmt.Sprintf("avg: %.2f", stat.Mean(useds, nil)))
		fmt.Println("--------------")
	}
}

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
