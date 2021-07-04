package raft

import (
	"sort"
	"strconv"
	"testing"

	"g.tesamc.com/IT/keeper/pkg/meta"

	"g.tesamc.com/IT/zaipkg/uid"

	"g.tesamc.com/IT/zaipkg/config/settings"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/assert"
)

func TestISTM_Keeper(t *testing.T) {

	s := newISTM(1, 1)

	var nodeID uint64 = 1
	addr := "addr"

	sm, _ := makeStatement(MethodKeeperAdd, &uintm{nodeID}, &stringm{addr}, 0)

	_, err := s.addKeeper(sm)
	if err != nil {
		t.Fatal(err)
	}

	v, err := s.getKeeper(nil)
	if err != nil {
		t.Fatal(err)
	}

	kps := v.(map[uint64]string)

	assert.Equal(t, 1, len(kps))
	assert.Equal(t, addr, kps[nodeID])

	sm, _ = makeStatement(MethodKeeperRemove, &uintm{nodeID}, nil, 0)

	_, err = s.removeKeeper(sm)
	if err != nil {
		t.Fatal(err)
	}

	v, err = s.getKeeper(nil)
	if err != nil {
		t.Fatal(err)
	}

	kps = v.(map[uint64]string)

	assert.Equal(t, 0, len(kps))
	assert.Equal(t, "", kps[1])
}

// TODO add internal logic testing
// TODO compare returned states
func TestISTM_ZBufPutGet(t *testing.T) {

	s := newISTM(1, 1)

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufPut, nil, &metapb.ZBuf{
			Id:    strconv.Itoa(i),
			State: metapb.ZBufState(uint32(i)),
		}, 0)

		_, err := s.putZBuf(sm)
		if err != nil {
			t.Fatal(err)
		}
	}

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufsGet, &uintm{uint64(i)}, nil, 0)

		v, err := s.getZBufs(sm)
		if err != nil {
			t.Fatal(err)
		}

		zBufs := v.([]*metapb.ZBuf)

		assert.Equal(t, 1, len(zBufs))
		assert.Equal(t, strconv.Itoa(i), zBufs[0].Id)
		assert.Equal(t, uint32(metapb.ZBufState(i)), uint32(zBufs[0].GetState()))
	}

	for i := 0; i < 4; i++ {
		sm, _ := makeStatement(MethodZBufGet, &stringm{strconv.Itoa(i)}, nil, 0)

		v, err := s.getZBuf(sm)
		if err != nil {
			t.Fatal(err)
		}

		zBuf := v.(*metapb.ZBuf)

		assert.Equal(t, strconv.Itoa(i), zBuf.Id)
		assert.Equal(t, uint32(metapb.ZBufState(i)), uint32(zBuf.GetState()))
	}
}

func TestISTM_ZBufParamsPutGet(t *testing.T) {
	s := newISTM(1, 1)

	sm, _ := makeStatement(MethodZBufParamsPut, nil, &stmpb.ZBufParams{
		Replicas: 2,
		ExtsParams: map[uint32]*stmpb.ExtParams{
			1: &stmpb.ExtParams{
				Version:  1,
				DiskSize: 2,
				ExtSize:  3,
			},
		},
	}, 0)

	v, err := s.putZBufParams(sm)
	if err != nil {
		t.Fatal(err)
	}

	ret := new(stmpb.ZBufParams)
	err = ret.Unmarshal(v.Data)
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, uint32(2), ret.GetReplicas())

	assert.Equal(t, &stmpb.ExtParams{
		Version:  1,
		DiskSize: 2,
		ExtSize:  3,
	}, ret.ExtsParams[1])
}

func TestISTM_GroupAddGet(t *testing.T) {
	s := newISTM(1, 1)

	groups := make([]*metapb.Group, 0, 3)
	for i := 0; i < 3; i++ {
		groups = append(groups, &metapb.Group{
			Version: uint32(settings.ExtV1),
			State:   metapb.GroupState_Group_Read,
			Exts: map[uint32]*metapb.Extent{
				uint32(i + 1): &metapb.Extent{
					DiskId:     strconv.Itoa(i),
					InstanceId: strconv.Itoa(i),
					Size_:      1,
				},
			},
		})
	}

	sm, _ := makeStatement(MethodGroupsAdd, nil, &metapb.Groups{Groups: groups}, 1)

	_, err := s.addGroups(sm)
	if err != nil {
		t.Fatal(err)
	}

	sm, _ = makeStatement(MethodGroupsGet, &uintm{uint64(metapb.GroupState_Group_Read)}, nil, 0)

	v, err := s.getGroups(sm)
	if err != nil {
		t.Fatal(err)
	}
	gps := v.([]*metapb.Group)
	assert.Equal(t, 3, len(gps))

	for i := 0; i < 3; i++ {
		sm, _ = makeStatement(MethodGroupGet, &uintm{uint64(i + 1)}, nil, 0)
		v, err := s.getGroup(sm)
		if err != nil {
			t.Fatal(err)
		}
		g := v.(*metapb.Group)
		assert.Equal(t, uint32(i+1), g.Id)
		assert.Equal(t, 1, len(g.Exts))
	}

	for i := 0; i < 3; i++ {
		assert.Equal(t, 1, len(s.STM.DeviceExts[strconv.Itoa(i)].Exts[strconv.Itoa(i)].Set))
	}
}

func TestISTM_ExtentsUpdate(t *testing.T) {
	s := newISTM(1, 1)

	exts := make([]*metapb.Extent, 3)
	for i := 0; i < 3; i++ {
		exts[i] = &metapb.Extent{
			Id:         uid.MakeExtID(uint16(i+1), 1),
			DiskId:     strconv.Itoa(i),
			InstanceId: strconv.Itoa(i),
			Size_:      1,
		}
	}

	sm, _ := makeStatement(MethodExtentsUpdate, nil, &metapb.Extents{Exts: exts}, 0)

	v, err := s.updateExt(sm)
	if err != nil {
		t.Fatal(err)
	}

	if v.Data != nil {
		t.Fatal("should be nil because don't allow adding non-existed extent in update")
	}

	groups := make([]*metapb.Group, 0, 3)
	for i := 0; i < 3; i++ {
		groups = append(groups, &metapb.Group{
			Version: uint32(settings.ExtV1),
			State:   metapb.GroupState_Group_ReadWrite,
			Exts: map[uint32]*metapb.Extent{
				1: &metapb.Extent{
					DiskId:     strconv.Itoa(i),
					InstanceId: strconv.Itoa(i),
					Size_:      1,
				},
			},
		})
	}

	sm, _ = makeStatement(MethodGroupsAdd, nil, &metapb.Groups{Groups: groups}, 1)

	_, err = s.addGroups(sm)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		assert.Equal(t, metapb.GroupState_Group_ReadWrite, s.STM.Groups[uint32(i)+1].State)
	}

	for i := 0; i < 3; i++ {
		sm, _ = makeStatement(MethodGroupGet, &uintm{uint64(i + 1)}, nil, 0)
		vi, err := s.getGroup(sm)
		if err != nil {
			t.Fatal(err)
		}
		g := vi.(*metapb.Group)

		assert.Equal(t, metapb.GroupState_Group_ReadWrite, g.State)

		exts[i] = g.Exts[uid.MakeExtID(uint16(g.Id), 1)]
		exts[i] = proto.Clone(exts[i]).(*metapb.Extent)
		exts[i].LastUpdate = 1
		exts[i].Avail = 1
		exts[i].State = metapb.ExtentState_Extent_Full
	}

	sm, _ = makeStatement(MethodExtentsUpdate, nil, &metapb.Extents{Exts: exts}, 0)

	s.STM.Replicas = 1

	v, err = s.updateExt(sm)
	if err != nil {
		t.Fatal(err)
	}

	ret := new(metapb.Extents)
	err = ret.Unmarshal(v.Data)
	if err != nil {
		t.Fatal(err)
	}

	for i := range ret.Exts {
		assert.Equal(t, int64(1), ret.Exts[i].LastUpdate)
		assert.Equal(t, uint64(1), ret.Exts[i].Avail)
	}

	for i := 0; i < 3; i++ {
		assert.Equal(t, metapb.GroupState_Group_Read, s.STM.Groups[uint32(i)+1].State)
	}
}

func TestISTM_Collapse(t *testing.T) {
	s := newISTM(1, 1)

	groups := make([]*metapb.Group, 0, 3)
	for i := 0; i < 3; i++ {
		groups = append(groups, &metapb.Group{
			Version: uint32(settings.ExtV1),
			State:   metapb.GroupState_Group_Collapse,
			Exts: map[uint32]*metapb.Extent{
				1: &metapb.Extent{
					DiskId:     strconv.Itoa(i),
					InstanceId: strconv.Itoa(i),
					Size_:      1,
				},
			},
		})
	}

	sm, _ := makeStatement(MethodGroupsAdd, nil, &metapb.Groups{Groups: groups}, 1)

	_, err := s.addGroups(sm)
	if err != nil {
		t.Fatal(err)
	}

	v, err := s.listCollapse(nil)
	if err != nil {
		t.Fatal(err)
	}

	gids := v.([]uint32)
	sort.Slice(gids, func(i, j int) bool {
		return gids[i] < gids[j]
	})

	assert.Equal(t, []uint32{1, 2, 3}, gids)

	sm, _ = makeStatement(MethodCollapseRemove, &uintm{uint64(2)}, nil, 0)
	_, err = s.removeCollapse(sm)
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, 0, len(s.STM.DeviceExts["1"].Exts["1"].Set))
}

func TestISTM_Offline(t *testing.T) {

	s := newISTM(1, 1)

	s.STM.Replicas = 2
	s.STM.ExtParams = map[uint32]*stmpb.ExtParams{
		uint32(settings.ExtV1): &stmpb.ExtParams{
			Version:  uint32(settings.ExtV1),
			DiskSize: 1,
			ExtSize:  1,
		},
	}

	for i := 0; i < 5; i++ {
		sm, _ := makeStatement(MethodZBufPut, nil, &metapb.ZBuf{
			SupportedVersions: []uint32{uint32(settings.ExtV1)},
			Id:                uid.MakeInstanceID("cn", "sz", 1, int64(i)),
			State:             metapb.ZBufState_ZBuf_Up,
			Disks: map[string]*metapb.Disk{
				strconv.Itoa(i): &metapb.Disk{
					State:      metapb.DiskState_Disk_ReadWrite,
					Id:         strconv.Itoa(i),
					Size_:      7,
					Used:       0,
					Type:       metapb.DiskType_Disk_NVMe,
					InstanceId: uid.MakeInstanceID("cn", "sz", 1, int64(i)),
				},
			},
		}, 0)

		_, err := s.putZBuf(sm)
		if err != nil {
			t.Fatal(err)
		}
	}

	groups := make([]*metapb.Group, 0, 3)
	for i := 0; i < 3; i++ {
		groups = append(groups, &metapb.Group{
			Version:    uint32(settings.ExtV1),
			PreferDisk: metapb.DiskType_Disk_NVMe,
			State:      metapb.GroupState_Group_Collapse,
			Exts: map[uint32]*metapb.Extent{
				1: &metapb.Extent{
					DiskId:     strconv.Itoa(i),
					InstanceId: uid.MakeInstanceID("cn", "sz", 1, int64(i)),
					Size_:      1,
				},
				2: &metapb.Extent{
					DiskId:     strconv.Itoa(i + 3),
					InstanceId: uid.MakeInstanceID("cn", "sz", 1, int64(i+3)),
					Size_:      1,
				},
			},
		})
	}

	sm, _ := makeStatement(MethodGroupsAdd, nil, &metapb.Groups{Groups: groups}, 1)

	_, err := s.addGroups(sm)
	if err != nil {
		t.Fatal(err)
	}

	offlineZbufID := uid.MakeInstanceID("cn", "sz", 1, 1)

	offParams := &metapb.OfflinePrepareParams{
		Device: &metapb.DeviceScope{
			Name:       metapb.DeviceName_Device_ZBuf,
			DeviceId:   offlineZbufID,
			InstanceId: offlineZbufID,
		},
		Reason: metapb.OfflineReason_Offline_OP,
	}

	sm, _ = makeStatement(MethodOfflinePrepare, nil, offParams, 0)

	v, err := s.prepareOffline(sm)
	if err != nil {
		t.Fatal(err)
	}
	if v == nil {
		t.Fatal("should have exts")
	}

	prepRet := v.(*meta.OfflinePrepareRet)

	params, err := meta.GenOfflineExecParams(offParams, prepRet,
		1, []string{settings.IsolationInstance}, 2, map[uint16]uint64{settings.ExtV1: 1})
	if err != nil {
		t.Fatal(err)
	}

	sm, _ = makeStatement(MethodOfflineExec, nil, params, 0)

	_, err = s.execOffline(sm)
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, metapb.ZBufState_ZBuf_Offline, s.STM.Zbufs[offlineZbufID].GetState())
	assert.Equal(t, metapb.DiskState_Disk_Offline, s.STM.Zbufs[offlineZbufID].Disks["1"].GetState())
	assert.Equal(t, metapb.GroupState_Group_Read, s.STM.Groups[2].GetState())

	sealed, clone := 0, 0

	for i := 0; i < 3; i++ {
		state := s.STM.Groups[2].Exts[uid.MakeExtID(2, uint16(i+1))].State
		if state == metapb.ExtentState_Extent_Sealed {
			sealed++
		} else if state == metapb.ExtentState_Extent_Clone {
			clone++
		}
	}

	assert.Equal(t, 2, sealed)
	assert.Equal(t, 1, clone)

	v, err = s.listOfflineJob(nil)
	if err != nil {
		t.Fatal(err)
	}

	offJobs := v.([]*metapb.OfflineJob)
	assert.Equal(t, 2, len(offJobs))
}
