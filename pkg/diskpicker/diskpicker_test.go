package diskpicker

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/zaibyte/keeper/pkg/diskpicker/filter"
	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zaipkg/xmath/xrand"
	"github.com/zaibyte/zaipkg/xtest"
	"github.com/zaibyte/zproto/pkg/metapb"

	"gonum.org/v1/gonum/stat"
)

func TestNewNil(t *testing.T) {

	dp := New(nil, 1, []string{})
	d := dp.PickOne(0, 0, nil)
	assert.Nil(t, d)
}

// As the normal result shows:
// PickOneFast is balanced enough.
// PickOneRand is not so good, the max-min is quite large, cannot use it.
// PickOne which filter all disk is the best.
//
// With rand testing shows (start with a imbalanced cluster which has different usage disks):
// Only PickOne could work, others are too weak.

func TestLoadBalancePickOne(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickOne, false)
}

func TestLoadBalancePickOneFast(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickFast, false)
}

func TestLoadBalancePickOneRand(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickRand, false)
}

func TestLoadBalancePickOneRandUsed(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickOne, true)
}

func TestLoadBalancePickOneFastRandUsed(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickFast, true)
}

func TestLoadBalancePickOneRandRandUsed(t *testing.T) {
	if !xtest.IsPropEnabled() {
		t.Skip("skip property testing")
	}

	testLoadBalancePickOne(t, pickRand, true)
}

const (
	pickOne = iota
	pickFast
	pickRand
)

// randUsed indicates a cluster start with imbalanced disk usage.
func testLoadBalancePickOne(t *testing.T, method int, randUsed bool) {
	zbuf := 128
	diskPerIns := 16
	// For each pick cost 3, means about 80 times picking (extents) much bigger than real world extents number
	// on per disk. Enough big for observing the imbalance.
	dSize := 256

	zBufs := make([]*metapb.ZBuf, zbuf)

	var totalAvail uint64

	for i := 0; i < zbuf; i++ {
		insID := uid.GenRandInstanceID()

		disks := make(map[string]*metapb.Disk)
		for j := 0; j < diskPerIns; j++ {

			dt := metapb.DiskType_Disk_NVMe

			var used uint64 = 0
			if randUsed {
				used = uint64(xrand.Int63n(int64(dSize)))
			}
			if used > uint64(0.7*float64(dSize)) {
				used = uint64(0.7 * float64(dSize))
			}

			totalAvail += uint64(dSize) - 4 - used

			diskID := uid.GenRandDiskID()
			disks[diskID] = &metapb.Disk{
				State:      metapb.DiskState_Disk_ReadWrite,
				Id:         diskID,
				Size:       uint64(dSize),
				Used:       used,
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

	cnt := int(float64(totalAvail) / 3 * 0.1)

	for k := 1; k < 10; k += 1 {

		rate := 0.1 * float64(k)
		for j := 0; j < cnt; j++ {
			if method == pickFast {
				pd := dp.PickOneFast(metapb.DiskType_Disk_NVMe, nil)
				if pd != nil {
					pd.Used += 3
				}
			} else if method == pickOne {
				pd := dp.PickOne(settings.ExtV1, metapb.DiskType_Disk_NVMe, nil)
				if pd != nil {
					pd.Used += 3
				}
			} else {
				pd := dp.pickOneRand(metapb.DiskType_Disk_NVMe, nil)
				if pd != nil {
					pd.Used += 3
				}
			}
		}

		printResult := true
		if randUsed && k < 5 {
			printResult = false
		}

		if printResult {
			useds := make([]float64, 0, zbuf*diskPerIns)

			for _, zBuf := range zBufs {
				for _, zd := range zBuf.Disks {
					useds = append(useds, float64(zd.GetUsed()))
				}
			}

			fmt.Println(fmt.Sprintf("used_percent: %.2f", rate))
			fmt.Println(fmt.Sprintf("std_dev: %.2f", stat.StdDev(useds, nil)))
			v, c := stat.Mode(useds, nil)
			fmt.Println(fmt.Sprintf("mode val: %.2f, cnt: %.2f", v, c))

			var min, max, total float64
			min = float64(dSize)
			max = 0
			for _, u := range useds {
				total += u
				if u < min {
					min = u
				}
				if u > max {
					max = u
				}
			}

			fmt.Println(fmt.Sprintf("avg: %.2f, min: %.2f, max: %.2f, max-min: %.2f",
				total/float64(len(useds)), min, max, max-min))
			fmt.Println("--------------")
		}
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
				Size:       4096,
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

	benchDiskPickerPickOne(b, 256, 16, false)
}

// Test PickOne perf with middle disks set.
func BenchmarkDiskPicker_PickOneMid(b *testing.B) {
	benchDiskPickerPickOne(b, 16, 16, false)
}

// Test PickOne perf with small disks set.
func BenchmarkDiskPicker_PickOneSmall(b *testing.B) {
	benchDiskPickerPickOne(b, 3, 16, false)
}

// Test PickOne perf with large disks set.
func BenchmarkDiskPicker_PickOneLargeFast(b *testing.B) {

	benchDiskPickerPickOne(b, 256, 16, true)
}

// Test PickOne perf with middle disks set.
func BenchmarkDiskPicker_PickOneMidFast(b *testing.B) {
	benchDiskPickerPickOne(b, 16, 16, true)
}

// Test PickOne perf with small disks set.
func BenchmarkDiskPicker_PickOneSmallFast(b *testing.B) {
	benchDiskPickerPickOne(b, 3, 16, true)
}

func benchDiskPickerPickOne(b *testing.B, zbuf, diskPerIns int, isFast bool) {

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
				Size:       4096,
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

func (r *DiskPicker) pickOneRand(diskType metapb.DiskType, coLocationDisks []*metapb.Disk) *metapb.Disk {

	var coInsID0, coInsID1 string

	if len(coLocationDisks) != 0 {
		coInsID0 = coLocationDisks[0].GetInstanceId()
		if len(coLocationDisks) > 1 { // 3 replicas.
			coInsID1 = coLocationDisks[1].GetInstanceId()
		}
	}

	var d0 *metapb.Disk

	if diskType == metapb.DiskType_Disk_NVMe {
		for {
			d0 = r.disksNVMe[xrand.Int63n(int64(len(r.disksNVMe)))]
			insID := d0.GetInstanceId()
			if insID == coInsID0 || insID == coInsID1 {
				continue
			}
			if !filter.IsAvailForExt(d0, r.minDiskSpace) {
				continue
			}
			break
		}
	}

	return d0
}
