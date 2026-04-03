package raft

import (
	"encoding/binary"
	"fmt"
	"io"
	"io/ioutil"
	"math"

	"github.com/zaibyte/keeper/pkg/config"

	"github.com/zaibyte/keeper/pkg/meta"
	"github.com/zaibyte/zaipkg/bitmap"
	"github.com/zaibyte/zaipkg/extutil"
	"github.com/zaibyte/zaipkg/grouputil"
	"github.com/zaibyte/zaipkg/orpc"
	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zaipkg/vdisk"
	"github.com/zaibyte/zaipkg/xerrors"
	"github.com/zaibyte/zaipkg/xlog"
	"github.com/zaibyte/zaipkg/zbufutil"
	"github.com/zaibyte/zproto/pkg/keeperpb"
	"github.com/zaibyte/zproto/pkg/metapb"
	"github.com/zaibyte/zproto/pkg/stmpb"

	stm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/proto"
)

// Methods.
const (
	MethodKeeperAdd = iota
	MethodKeeperGet
	MethodKeeperRemove

	MethodZBufsGet
	MethodZBufGet
	MethodZBufPut
	MethodZBufParamsPut

	MethodGroupsGet
	MethodGroupGet
	MethodGroupsAddPrepare
	MethodGroupsAdd
	MethodExtentsUpdate

	MethodCollapseList
	MethodCollapseRemove
	MethodUnhealthyList
	MethodOfflineJobList
	MethodOfflinePrepare
	MethodOfflineExec
	MethodStmDump
	MethodClean
)

// ISTM implements IStateMachine, a standard state machine which supports concurrency under RWMutex protection.
type ISTM struct {
	// Protobuf has a hard limit of 2GB, enough for Keeper STM.
	// Using protobuf helping to make snapshot easier :D
	STM *stmpb.STM
}

func NewISTM(clusterID, nodeID uint64) stm.IStateMachine {
	return newISTM(clusterID, nodeID)
}

// NewISTM creates stm.IStateMachine which protected by sync.Mutex.
func newISTM(clusterID, nodeID uint64) *ISTM {

	return &ISTM{
		STM: &stmpb.STM{
			// All ids start from 1, for checking non-nil value easier.
			Version: 1,

			ClusterId: clusterID,
			NodeId:    nodeID,

			Keepers: make(map[uint64]string),

			Zbufs: make(map[string]*metapb.ZBuf),

			LastGroupId:    0,
			GroupIdsBitmap: bitmap.New(65536),
			Groups:         make(map[uint32]*metapb.Group),

			Offlines:  make(map[uint64]*metapb.OfflineJob),
			NextJobId: 1,

			ExtParams: make(map[uint32]*stmpb.ExtParams),
			Replicas:  0,

			DeviceExts: make(map[string]*stmpb.DiskExtent),

			CloneOids:  make(map[uint64]uint64),
			CloneTotal: make(map[uint64]uint64),
		},
	}
}

func (s *ISTM) Lookup(i interface{}) (interface{}, error) {
	sm := i.(*stmpb.Statement)

	method := sm.GetMethod()

	switch method {

	case MethodKeeperGet:
		return s.getKeeper(sm)

	case MethodZBufsGet:
		return s.getZBufs(sm)
	case MethodZBufGet:
		return s.getZBuf(sm)

	case MethodGroupsGet:
		return s.getGroups(sm)
	case MethodGroupGet:
		return s.getGroup(sm)
	case MethodGroupsAddPrepare:
		return s.prepareAddGroups(sm)

	case MethodUnhealthyList:
		return s.listUnhealthy(sm)
	case MethodOfflineJobList:
		return s.listOfflineJob(sm)
	case MethodCollapseList:
		return s.listCollapse(sm)
	case MethodOfflinePrepare:
		return s.prepareOffline(sm)
	case MethodStmDump:
		return s.dump(sm)

	}

	return nil, nil
}

func (s *ISTM) Update(bytes []byte) (stm.Result, error) {

	var ret stm.Result
	sm := new(stmpb.Statement)
	err := proto.Unmarshal(bytes, sm)
	if err != nil {
		return ret, xerrors.WithMessage(orpc.ErrInternalServer, fmt.Sprintf("invalid update cmd: %s", err.Error()))
	}

	version := sm.GetVersion()
	if version != 0 {
		if version != s.getVersion() {
			return stm.Result{Value: meta.StmRejected}, nil
		}
	}

	method := sm.GetMethod()

	var f func(sm *stmpb.Statement) (stm.Result, error)

	switch method {
	case MethodKeeperAdd:
		f = s.addKeeper
	case MethodKeeperRemove:
		f = s.removeKeeper

	case MethodZBufPut:
		f = s.putZBuf
	case MethodZBufParamsPut:
		f = s.putZBufParams

	case MethodGroupsAdd:
		f = s.addGroups
	case MethodExtentsUpdate:
		f = s.updateExt

	case MethodCollapseRemove:
		f = s.removeCollapse
	case MethodOfflineExec:
		f = s.execOffline
	case MethodClean:
		f = s.clean

	}

	if f == nil {
		// If method not found, do nothing.
		xlog.Warnf("stm meed method: %d not found", method)
		return stm.Result{Value: meta.StmApplied}, nil
	}

	ret, err = f(sm)
	if err != nil {
		return ret, err
	}
	if ret.Value == meta.StmApplied {
		s.STM.Version += 1
	}

	return ret, nil
}

func (s *ISTM) SaveSnapshot(writer io.Writer, _collection stm.ISnapshotFileCollection, i <-chan struct{}) error {

	d, err := proto.Marshal(s.STM)
	if err != nil {
		xlog.Errorf("failed to save stm snapshot: stm marshal failed: %s", err.Error())
		return err
	}

	_, err = writer.Write(d)

	return err
}

func (s *ISTM) RecoverFromSnapshot(reader io.Reader, _files []stm.SnapshotFile, i <-chan struct{}) error {

	data, err := ioutil.ReadAll(reader)
	if err != nil {
		return err
	}

	return proto.Unmarshal(data, s.STM)
}

func (s *ISTM) Close() error {
	return nil
}

func (s *ISTM) getKeeper(_sm *stmpb.Statement) (interface{}, error) {

	ret := make(map[uint64]string)
	for id, addr := range s.STM.Keepers {
		ret[id] = addr
	}
	return ret, nil
}

func (s *ISTM) getZBufs(sm *stmpb.Statement) (interface{}, error) {

	k := new(uintm)
	_ = k.Unmarshal(sm.Key)

	state := metapb.ZBufState(k.v)

	return getZBufsRet{
		zBufs:   s.getZBufsByState(state),
		version: s.getVersion(),
	}, nil
}

func (s *ISTM) getZBufsByState(state metapb.ZBufState) []*metapb.ZBuf {

	zBufs := make([]*metapb.ZBuf, 0, len(s.STM.Zbufs))
	target := func(zBuf *metapb.ZBuf) bool {
		return true
	}
	if state != metapb.ZBufState_ZBuf_All {
		target = func(zBuf *metapb.ZBuf) bool {
			return zBuf.GetState() == state
		}
	}
	for _, zBuf := range s.STM.Zbufs {
		if target(zBuf) {
			zBufs = append(zBufs, proto.Clone(zBuf).(*metapb.ZBuf))
		}
	}

	return zBufs
}

func (s *ISTM) getVersion() uint64 {
	return s.STM.Version
}

func (s *ISTM) getZBuf(sm *stmpb.Statement) (interface{}, error) {

	id := new(stringm)
	_ = id.Unmarshal(sm.GetKey())

	ret := proto.Clone(s.STM.Zbufs[id.v]).(*metapb.ZBuf)
	return ret, nil
}

func (s *ISTM) getGroups(sm *stmpb.Statement) (interface{}, error) {

	k := new(uintm)
	_ = k.Unmarshal(sm.Key)

	state := metapb.GroupState(k.v)

	groups := make([]*metapb.Group, 0, len(s.STM.Groups))
	target := func(group *metapb.Group) bool {
		return true
	}
	if state != metapb.GroupState_Group_All {
		target = func(group *metapb.Group) bool {
			return group.GetState() == state
		}
	}
	for _, group := range s.STM.Groups {
		if target(group) {
			groups = append(groups, proto.Clone(group).(*metapb.Group))
		}
	}

	return groups, nil
}

func (s *ISTM) getGroup(sm *stmpb.Statement) (interface{}, error) {

	k := new(uintm)
	_ = k.Unmarshal(sm.Key)
	id := uint32(k.v)

	ret := proto.Clone(s.STM.Groups[id]).(*metapb.Group)
	return ret, nil
}

func (s *ISTM) prepareAddGroups(_sm *stmpb.Statement) (interface{}, error) {

	ret := meta.PrepareAddGroupsRet{}
	ret.ZBufs = s.getZBufsByState(metapb.ZBufState_ZBuf_Up)
	ret.Version = s.getVersion()
	ret.Stats = make(map[uint64]meta.GroupAttrWritableStat)

	for _, g := range s.STM.Groups {

		if g.State != metapb.GroupState_Group_ReadWrite {
			continue
		}

		v := g.Version
		dt := g.PreferDisk

		attr := config.MakeGroupAttr(v, uint32(dt))

		info, ok := ret.Stats[attr]
		if !ok {
			ret.Stats[attr] = meta.GroupAttrWritableStat{
				Cnt:   1,
				Avail: g.Avail,
			}
		} else {
			cnt, avail := info.Cnt, info.Avail
			ret.Stats[attr] = meta.GroupAttrWritableStat{
				Cnt:   cnt + 1,
				Avail: avail + g.Avail,
			}
		}
	}

	return ret, nil
}

func (s *ISTM) listUnhealthy(_sm *stmpb.Statement) (interface{}, error) {

	ret := make([]*metapb.UnhealthyDevice, 0, 16)

	for _, zBuf := range s.STM.Zbufs {
		if zBuf.GetState() == metapb.ZBufState_ZBuf_Disconnected {

			inOff := false
			for _, off := range s.STM.Offlines {
				if off.Params.Device.DeviceId == zBuf.GetId() {
					inOff = true
					break
				}
			}
			if !inOff {
				ret = append(ret, &metapb.UnhealthyDevice{
					Device: &metapb.DeviceScope{
						Name:       metapb.DeviceName_Device_ZBuf,
						DeviceId:   zBuf.GetId(),
						InstanceId: zBuf.GetId(),
					},
					Reason: metapb.UnhealthyReason_Disconnected,
				})
			}
		}

		for _, disk := range zBuf.GetDisks() {

			if disk.GetState() == metapb.DiskState_Disk_Broken {

				inOff := false
				for _, off := range s.STM.Offlines {
					if off.Params.Device.DeviceId == disk.GetId() {
						inOff = true
						break
					}
				}

				if !inOff {
					ret = append(ret, &metapb.UnhealthyDevice{
						Device: &metapb.DeviceScope{
							Name:       metapb.DeviceName_Device_Disk,
							DeviceId:   disk.GetId(),
							InstanceId: disk.GetInstanceId(),
						},
						Reason: metapb.UnhealthyReason_Broken,
					})
				}
			}
		}
	}

	return ret, nil
}

func (s *ISTM) listOfflineJob(_sm *stmpb.Statement) (interface{}, error) {

	ret := make([]*metapb.OfflineJob, 0, 16) // 16 is enough as beginning.

	for _, job := range s.STM.Offlines {
		ret = append(ret, proto.Clone(job).(*metapb.OfflineJob))
	}

	return ret, nil
}

func (s *ISTM) listCollapse(_sm *stmpb.Statement) (interface{}, error) {

	ret := make([]uint32, 0, 16) // 16 is enough as beginning.

	for _, group := range s.STM.Groups {
		if group.GetState() == metapb.GroupState_Group_Collapse {
			ret = append(ret, group.GetId())
		}
	}

	return ret, nil
}

func (s *ISTM) prepareOffline(sm *stmpb.Statement) (interface{}, error) {

	var params metapb.OfflinePrepareParams
	err := proto.Unmarshal(sm.Value, &params)
	if err != nil {
		return nil, err
	}

	job := s.getOfflineJob(params.GetDevice())
	if job != nil {
		return &meta.OfflinePrepareRet{
			Job:        proto.Clone(job).(*metapb.OfflineJob),
			ZBufs:      nil,
			DeviceExts: nil,
			Version:    0,
		}, nil
	}

	exts := s.searchExtWithDevice(params.GetDevice())

	if exts == nil {
		return nil, nil // Nothing to do.
	}

	groups := s.searchGroupByDevExt(exts)

	return &meta.OfflinePrepareRet{
		Job:        nil,
		ZBufs:      s.getZBufsByState(metapb.ZBufState_ZBuf_Up),
		DeviceExts: exts,
		Groups:     groups,
		Version:    s.getVersion(),
	}, nil
}

func (s *ISTM) dump(_sm *stmpb.Statement) (interface{}, error) {
	return proto.Marshal(s.STM)
}

// genNextGroupID generates next avail group id.
func (s *ISTM) genNextGroupID() (uint32, error) {

	var id uint32
	for i := 1; i < math.MaxUint16; i++ {
		if _, ok := s.STM.Groups[uint32(i)]; ok {
			continue
		}
		id = uint32(i)
		return id, nil
	}
	return 0, xerrors.WithMessage(orpc.ErrBoxFull, "group_id run out of")
}

// searchExtWithDevice searches extents return with their devices.
func (s *ISTM) searchExtWithDevice(scope *metapb.DeviceScope) map[string]*stmpb.DiskExtent {

	devExts := make(map[string]*stmpb.DiskExtent)

	isDisk := scope.Name == metapb.DeviceName_Device_Disk

	insExts := s.STM.DeviceExts[scope.InstanceId]

	if isDisk {

		if insExts.Exts[scope.DeviceId] == nil {
			return nil
		}

		devExts[scope.InstanceId] = &stmpb.DiskExtent{
			Exts: map[string]*stmpb.ExtentSet{
				scope.DeviceId: proto.Clone(insExts.Exts[scope.DeviceId]).(*stmpb.ExtentSet),
			},
		}

		return devExts

	} else {

		if insExts == nil {
			return nil
		}

		devExts[scope.InstanceId] = proto.Clone(insExts).(*stmpb.DiskExtent)

		return devExts
	}
}

func (s *ISTM) searchExt(scope *metapb.DeviceScope) []*metapb.Extent {

	isDisk := scope.Name == metapb.DeviceName_Device_Disk

	des := s.STM.DeviceExts[scope.InstanceId].GetExts()

	var ret []*metapb.Extent
	if isDisk {
		ret = make([]*metapb.Extent, 0, 32)

		for _, ext := range des[scope.DeviceId].Set {
			ret = append(ret, ext)
		}

	} else {
		ret = make([]*metapb.Extent, 0, 16*32)

		for _, exts := range des {
			for _, ext := range exts.Set {
				ret = append(ret, ext)
			}
		}
	}

	return ret
}

func (s *ISTM) searchGroupByDevExt(exts map[string]*stmpb.DiskExtent) map[uint32]*metapb.Group {

	groups := make(map[uint32]*metapb.Group)
	for _, diskExts := range exts {
		for _, extSet := range diskExts.Exts {
			for _, ext := range extSet.Set {
				gid := uid.GetGroupID(ext.GetId())
				group := s.STM.Groups[gid]
				groups[gid] = proto.Clone(group).(*metapb.Group)
				groups[gid].GetExts()[ext.GetId()] = ext // Using origin extent point.
			}
		}
	}
	return groups
}

func (s *ISTM) searchGroupByExt(exts []*metapb.Extent) map[uint32]*metapb.Group {

	groups := make(map[uint32]*metapb.Group)
	for _, ext := range exts {
		gid := uid.GetGroupID(ext.GetId())
		group := s.STM.Groups[gid]
		groups[gid] = proto.Clone(group).(*metapb.Group)
		groups[gid].GetExts()[ext.GetId()] = ext // Using origin extent point.
	}
	return groups
}

func (s *ISTM) getOfflineJob(device *metapb.DeviceScope) *metapb.OfflineJob {

	for _, job := range s.STM.Offlines {
		if job.Params.GetDevice().GetName() == device.GetName() {
			if job.Params.GetDevice().GetDeviceId() == device.GetDeviceId() {
				return job // Ignore reason here, because broken/offline will trigger the same action.
			}
		}
	}

	return nil
}

func (s *ISTM) addKeeper(sm *stmpb.Statement) (stm.Result, error) {
	nodeID := binary.LittleEndian.Uint64(sm.GetKey())

	addr := new(stringm)
	_ = addr.Unmarshal(sm.GetValue())

	s.STM.Keepers[nodeID] = addr.v
	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) removeKeeper(sm *stmpb.Statement) (stm.Result, error) {

	nodeID := binary.LittleEndian.Uint64(sm.GetKey())
	delete(s.STM.Keepers, nodeID)
	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) putZBuf(sm *stmpb.Statement) (stm.Result, error) {

	zBuf := new(metapb.ZBuf)
	err := proto.Unmarshal(sm.GetValue(), zBuf)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	id := zBuf.GetId()

	old, ok := s.STM.Zbufs[id]
	if ok {

		if zBuf.LastHeartbeat >= old.LastHeartbeat {
			if zBuf.GetState() != metapb.ZBufState_ZBuf_Tombstone {
				// new LastHeartbeat may equal to old one, when we want to set zBuf disconnected.
				updateZBuf(old, zBuf)
			}
		}
	}

	s.STM.Zbufs[id] = zBuf

	states := new(keeperpb.ZBufStateResponse)
	states.State = zBuf.GetState()
	states.DiskStates = make(map[string]metapb.DiskState)
	for _, disk := range zBuf.Disks {
		ds := disk.GetState()
		states.DiskStates[disk.GetId()] = ds
	}

	data, _ := proto.Marshal(states)

	return stm.Result{Value: meta.StmApplied, Data: data}, nil
}

func (s *ISTM) putZBufParams(sm *stmpb.Statement) (stm.Result, error) {

	params := new(stmpb.ZBufParams)
	err := proto.Unmarshal(sm.GetValue(), params)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	ret := new(stmpb.ZBufParams) // ret is the params in stm.

	if params.GetReplicas() != 0 {
		if s.STM.GetReplicas() == 0 {
			s.STM.Replicas = params.GetReplicas()
		}
	}

	ret.Replicas = s.STM.Replicas

	if len(params.GetExtsParams()) != 0 {
		for ver, p := range params.GetExtsParams() {
			if _, ok := s.STM.GetExtParams()[ver]; !ok {
				s.STM.GetExtParams()[ver] = proto.Clone(p).(*stmpb.ExtParams)
			}
		}
	}

	ret.ExtsParams = make(map[uint32]*stmpb.ExtParams)
	for k, v := range s.STM.ExtParams {
		ret.ExtsParams[k] = proto.Clone(v).(*stmpb.ExtParams)
	}

	d, _ := proto.Marshal(ret)

	return stm.Result{Value: meta.StmApplied, Data: d}, nil
}

func (s *ISTM) addGroups(sm *stmpb.Statement) (stm.Result, error) {

	gps := new(metapb.Groups)
	err := proto.Unmarshal(sm.GetValue(), gps)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	ids := make([]uint32, len(gps.GetGroups()))

	lastID := s.STM.GetLastGroupId()
	nextID := lastID + 1
	bm := bitmap.Bitmap(s.STM.GetGroupIdsBitmap())

	for i := range ids {

		var id uint32
		for j := nextID; j <= uid.MaxGroupID; j++ {
			if !bm.Get(int(j)) {
				id = j
				nextID++
				break
			}
		}
		if id == 0 {
			for j := uint32(1); j < nextID; j++ {
				if !bm.Get(int(j)) {
					id = j
					break
				}
			}
		}
		if id == 0 {
			d := new(keeperpb.Error)
			d.Code = uint32(orpc.ErrBoxFull)
			data, _ := proto.Marshal(d)

			return stm.Result{Value: meta.StmRejected, Data: data}, nil
		}

		ids[i] = id
		lastID = id
	}

	for i, gp := range gps.GetGroups() {
		gID := ids[i]
		gp.Id = ids[i]

		seqs := make([]uint32, 0, len(gp.GetExts()))

		for j := range gp.GetExts() { // j is seq_id.
			seqs = append(seqs, j)
		}

		for _, j := range seqs {
			extID := uid.MakeExtID(gID, uint16(j))
			ext := gp.Exts[j]
			ext.Id = extID
			if ext.GetSize() == 0 {
				ext.Size = s.STM.ExtParams[s.STM.Groups[uid.GetGroupID(ext.GetId())].Version].ExtSize
				if ext.GetAvail() == 0 {
					ext.Avail = ext.Size
				}
			}
			gp.Exts[extID] = ext

			s.addExtToDevice(ext)
		}

		for _, seq := range seqs {
			delete(gp.GetExts(), seq) // Delete exts with only seq_id.
		}

		s.STM.Groups[gID] = gp
	}
	// We won't update disk usage here, because I think it's better to use different logic to handle different scope
	// if we could.

	s.STM.LastGroupId = lastID
	for _, id := range ids {
		bm.Set(int(id), true)
	}

	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) addExtToDevice(ext *metapb.Extent) {

	diskID := ext.GetDiskId()
	insID := ext.GetInstanceId()

	_, ok := s.STM.DeviceExts[insID]
	if !ok {
		s.STM.DeviceExts[insID] = &stmpb.DiskExtent{
			Exts: make(map[string]*stmpb.ExtentSet),
		}
	}

	_, ok = s.STM.DeviceExts[insID].Exts[diskID]
	if !ok {
		s.STM.DeviceExts[insID].Exts[diskID] = &stmpb.ExtentSet{
			Set: make(map[uint32]*metapb.Extent),
		}
	}

	s.STM.DeviceExts[insID].Exts[diskID].Set[ext.Id] = ext
}

func (s *ISTM) updateExt(sm *stmpb.Statement) (stm.Result, error) {
	exts := new(metapb.Extents)
	err := proto.Unmarshal(sm.GetValue(), exts)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	s.doUpdateExt(exts.GetExts(), false)
	zBufExts := s.searchExt(&metapb.DeviceScope{
		Name:       metapb.DeviceName_Device_ZBuf,
		DeviceId:   "",
		InstanceId: exts.Exts[0].GetInstanceId(),
	})
	if len(zBufExts) == 0 {
		return stm.Result{Value: meta.StmApplied}, nil
	}

	newExts := proto.Clone(&metapb.Extents{Exts: zBufExts}).(*metapb.Extents) // Clone before return out.
	data, err := proto.Marshal(newExts)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	return stm.Result{Value: meta.StmApplied, Data: data}, nil
}

func (s *ISTM) removeCollapse(sm *stmpb.Statement) (stm.Result, error) {

	k := new(uintm)
	_ = k.Unmarshal(sm.Key)

	gid := uint32(k.v)

	g, ok := s.STM.Groups[gid]
	if !ok {
		return stm.Result{Value: meta.StmRejected}, nil
	}

	if g.GetState() != metapb.GroupState_Group_Collapse {
		return stm.Result{Value: meta.StmRejected}, nil
	}

	s.removeGroup(g)

	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) removeGroup(g *metapb.Group) {
	for _, ext := range g.Exts {
		insID := ext.GetInstanceId()
		diskID := ext.GetDiskId()

		delete(s.STM.DeviceExts[insID].Exts[diskID].Set, ext.GetId())
	}

	delete(s.STM.Groups, g.Id)

	bm := bitmap.Bitmap(s.STM.GroupIdsBitmap)
	bm.Set(int(g.Id), false)
}

func (s *ISTM) execOffline(sm *stmpb.Statement) (stm.Result, error) {

	params := new(metapb.OfflineExecParams)
	err := proto.Unmarshal(sm.GetValue(), params)
	if err != nil {
		return stm.Result{Value: meta.StmRejected}, err
	}

	zBufJob := params.GetZBuf_Job()
	var parentID uint64 = 0
	if zBufJob != nil {
		zBufJob.Id = s.STM.NextJobId
		s.STM.Offlines[zBufJob.Id] = zBufJob
		parentID = zBufJob.Id
		s.STM.NextJobId++
		s.STM.Zbufs[zBufJob.Params.Device.GetDeviceId()].State = metapb.ZBufState_ZBuf_Offline
	}

	diskJob := params.GetDiskJob()
	for _, job := range diskJob {
		id := s.STM.NextJobId
		s.STM.Offlines[id] = job.Job
		s.STM.NextJobId++

		device := job.Job.Params.Device

		odisk := s.STM.Zbufs[device.GetInstanceId()].Disks[device.GetDeviceId()]
		if odisk.GetState() != metapb.DiskState_Disk_Broken {
			odisk.State = metapb.DiskState_Disk_Offline
		}

		job.Job.ParentJobId = parentID

		for _, ext := range job.Exts {
			if ext.CloneJob != nil {
				ext.CloneJob.ParentId = id
				ext.CloneJob.Id = s.STM.NextJobId
				s.STM.NextJobId++
			}
			if ext.GetSize() == 0 {
				ext.Size = s.STM.ExtParams[s.STM.Groups[uid.GetGroupID(ext.GetId())].Version].ExtSize
				if ext.GetAvail() == 0 {
					ext.Avail = ext.Size
				}
			}
		}

		s.doUpdateExt(job.GetExts(), true)
	}

	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) clean(sm *stmpb.Statement) (stm.Result, error) {

	expiration, now := new(uintm), new(uintm)
	_ = expiration.Unmarshal(sm.Key)
	_ = now.Unmarshal(sm.Value)

	ex, n := int64(expiration.v), int64(now.v)

	s.cleanOffline(ex, n)

	s.cleanTombstone(ex, n)

	return stm.Result{Value: meta.StmApplied}, nil
}

func (s *ISTM) cleanOffline(expiration, now int64) {

	for _, job := range s.STM.GetOfflines() {
		if now-expiration > job.LastUpdate {
			if job.State == metapb.OfflineState_Offline_Done {
				delete(s.STM.Offlines, job.GetId())
			}
		}
	}
}

func (s *ISTM) cleanTombstone(expiration, now int64) {

	for _, zBuf := range s.STM.Zbufs {
		if now-expiration > zBuf.LastHeartbeat {

			zBufDel := false
			if zBuf.State == metapb.ZBufState_ZBuf_Tombstone {
				zBufDel = true
				delete(s.STM.Zbufs, zBuf.GetId())

				exts := s.searchExt(&metapb.DeviceScope{
					Name:       metapb.DeviceName_Device_ZBuf,
					DeviceId:   zBuf.GetId(),
					InstanceId: zBuf.GetId(),
				})

				for _, ext := range exts {
					group := s.STM.Groups[uid.GetGroupID(ext.GetId())]
					delete(group.Exts, ext.GetId())
				}

				delete(s.STM.DeviceExts, zBuf.GetId())
			}
			if !zBufDel {
				for _, disk := range zBuf.GetDisks() {
					if disk.State == metapb.DiskState_Disk_Tombstone {
						delete(zBuf.Disks, disk.GetId())

						exts := s.searchExt(&metapb.DeviceScope{
							Name:       metapb.DeviceName_Device_Disk,
							DeviceId:   disk.GetId(),
							InstanceId: disk.GetInstanceId(),
						})

						for _, ext := range exts {
							group := s.STM.Groups[uid.GetGroupID(ext.GetId())]
							delete(group.Exts, ext.GetId())
						}

						delete(s.STM.DeviceExts[zBuf.GetId()].Exts, disk.GetId())
					}
				}
			}
		}
	}
}

// doUpdateExt does the in-place update extents process.
//
// allowAdd indicates exts could be not existed in stm before adding them into.
//
// For !allowAdd, means it's extent heartbeat:
// 1. clone job state & its parent
// 2. extent state & its group
//
// For allowAdd:
// 1. add clone job
// 2. add extent
// 3. same as !allowAdd
func (s *ISTM) doUpdateExt(exts []*metapb.Extent, allowAdd bool) {

	for _, ext := range exts {

		extID := ext.GetId()

		groupID := uid.GetGroupID(extID)

		gp, ok := s.STM.Groups[groupID]
		if !ok {
			continue // Just ignore wrong ext. zBuf can't receive the extent response will remove it.
		}

		gpExts := gp.GetExts()

		stmExt, ok := gpExts[extID]
		if !ok {
			if allowAdd {
				s.addExtToDevice(ext)
				gpExts[extID] = ext
			}
			continue
		}

		if !isValidExt(stmExt, ext) {
			continue
		}

		if !allowAdd { // !allowAdd means heartbeat. When allowAdd == true, we want 100% succeed when stm.Version is ok.
			if ext.GetLastUpdate() < stmExt.GetLastUpdate() {
				continue
			}
		}

		stmcj := stmExt.GetCloneJob()
		cj := ext.GetCloneJob()

		if stmcj == nil {
			if cj != nil {
				if !allowAdd {
					cj = nil // zBuf has old clone job states, should clean up. This job has been done.
				}
			}
			// Both nil, do nothing.
		} else { // Clone job is not nil in state machine.
			if cj == nil { // zBuf loses its clone_job.
				// Do nothing, heartbeat will return extent with clone_job in the next heartbeat round.
			} else { // Both of zBuf & stm have clone_job.

				if !stmcj.IsSource {

					if cj.OidsOid == 0 {
						oidsOID := s.STM.CloneOids[cj.Id]
						if oidsOID != 0 {
							cj.OidsOid = oidsOID
							cj.Total = s.STM.CloneTotal[cj.Total]
						}
					}

					if ext.State == metapb.ExtentState_Extent_Broken {
						cj.State = metapb.CloneJobState_CloneJob_Done // If ext broken, set clone job done.
					}

					if cj.GetState() == metapb.CloneJobState_CloneJob_Done { // stmExt job must not be done if not nil.
						extutil.SetState(ext, metapb.ExtentState_Extent_ReadWrite) // clone -> rw.
						ext.CloneJob = nil                                         // After clone_job done, no need to keep it.
						stmExt.CloneJob = nil
						var rwCnt, sealCnt = 0, 0
						for _, e := range gpExts { // Try to set ext (clone job src) read_write.

							if e.GetState() == metapb.ExtentState_Extent_ReadWrite {
								rwCnt++
							}
							if e.GetState() == metapb.ExtentState_Extent_Sealed {
								sealCnt++
							}

						}

						if rwCnt+sealCnt == len(gpExts) { // No clone, no broken, sealed should be readwrite.

							for _, e := range gpExts {

								if !s.isInOffline(e.GetDiskId()) { // If is in offline, still sealed.
									extutil.SetState(e, metapb.ExtentState_Extent_ReadWrite)
								}

								scj := e.GetCloneJob() // Try to release clone_job's source.
								if scj != nil {
									if scj.GetIsSource() {
										if scj.GetId() == cj.GetId() {
											e.CloneJob = nil // Set src nil after clone_job done.
											// No need to keep clone_job_id : oids_oid mapping
											// after things get done.
											delete(s.STM.CloneOids, scj.Id)
											delete(s.STM.CloneTotal, scj.Id)
										}
									}
								}
							}
						}

						off := s.STM.Offlines[cj.GetParentId()] // It must be disk.
						off.SonDone++
						// ext.LastUpdate could <= off.LastUpdate because there are multi extents belong to this offline job.
						// That not means we should not update the offline job's state.
						if ext.LastUpdate > off.LastUpdate {
							off.LastUpdate = ext.LastUpdate
						}
						if off.SonDone == off.SonTotal {
							off.State = metapb.OfflineState_Offline_Done
							s.STM.Zbufs[off.Params.GetDevice().GetInstanceId()].Disks[off.Params.GetDevice().DeviceId].State =
								metapb.DiskState_Disk_Tombstone
							if off.GetParentJobId() != 0 { // Has instance offline job.
								poff := s.STM.Offlines[off.GetParentJobId()]
								poff.SonDone++
								if poff.SonDone == poff.SonTotal {
									poff.State = metapb.OfflineState_Offline_Done
									s.STM.Zbufs[off.Params.GetDevice().GetInstanceId()].State =
										metapb.ZBufState_ZBuf_Tombstone
								}
								if ext.LastUpdate > poff.LastUpdate {
									poff.LastUpdate = ext.LastUpdate
								}
							}
						}
					}
				} else { // Is source.
					if stmcj.OidsOid == 0 && cj.OidsOid != 0 { // clone source init finished.
						s.STM.CloneOids[cj.Id] = cj.OidsOid
						s.STM.CloneTotal[cj.Id] = cj.Total
					}
				}
			}
		}

		copyExtent(stmExt, ext, false)

		minAvail := ext.GetSize()
		for _, e := range gpExts {
			if e.GetAvail() < minAvail {
				minAvail = e.GetAvail()
			}

		}
		gp.Avail = minAvail

		grouputil.SetStateByExt(gp, int(s.STM.GetReplicas()))

		createdFailed := false
		hasData := false
		if gp.State != metapb.GroupState_Group_ReadWrite { // There is at least broken one.
			for _, e := range gp.Exts {
				ess := e.State
				if e.Created == 0 && ess == metapb.ExtentState_Extent_Broken {
					createdFailed = true
				}
				if ess == metapb.ExtentState_Extent_Sealed || ess == metapb.ExtentState_Extent_Clone ||
					ess == metapb.ExtentState_Extent_Full {
					hasData = true
				}
			}
		}
		if createdFailed && !hasData {
			s.removeGroup(gp)
		}
	}
}

// isInOffline returns the disk is in the offline process or not.
func (s *ISTM) isInOffline(diskID string) bool {
	offJobs := s.STM.Offlines

	for _, job := range offJobs {
		if job.Params.GetDevice().DeviceId == diskID {
			return true
		}
	}
	return false
}

func copyExtent(dst, src *metapb.Extent, noState bool) {
	if !noState {
		extutil.SetState(dst, src.GetState())
	}
	dst.Avail = src.GetAvail()
	dst.LastUpdate = src.LastUpdate
	dst.Created = src.Created

	if src.CloneJob == nil {
		return
	}

	if dst.CloneJob == nil {
		dst.CloneJob = proto.Clone(src.CloneJob).(*metapb.CloneJob)
		return
	}

	dst.CloneJob.State = src.CloneJob.State
	dst.CloneJob.Done = src.CloneJob.Done
	if dst.CloneJob.OidsOid == 0 {
		dst.CloneJob.Total = src.CloneJob.Total
		dst.CloneJob.OidsOid = src.CloneJob.OidsOid
	}
}

// isValidExt checks the new extent is valid or not by comparing the infos with the one in keeper.
// We may use the same logic id (e.g., ext_id, group_id after removed broken/collapse one),
// but the origin broken machine doesn't know what have happened still tries to report.
// If return false, we should ignore the updating.
func isValidExt(kpOne, new *metapb.Extent) bool {
	// location labels in keeper must be the truth.
	if new.GetDiskId() != kpOne.GetDiskId() {
		return false
	}
	if new.GetInstanceId() != kpOne.GetInstanceId() {
		return false
	}
	return true
}

// updateZBuf updates zBuf & its disks' states by new states.
//
// Call it before changing zBuf in state machine, avoiding polluting zBuf meta,
// because the inconsistency may happen between zBuf server & keeper's stm,
// we must check old states and fix the inconsistency in new one.
//
// UpdateZBuf will only updates the elements which new one has.
// If doesn't have, elements in old one will be copied into new one,
// zBuf server will find it loses disks after receiving the response
// which brings disks it doesn't have.
func updateZBuf(old *metapb.ZBuf, new *metapb.ZBuf) {

	if new.GetState() == metapb.ZBufState_ZBuf_Disconnected {
		if old.GetState() == metapb.ZBufState_ZBuf_Up {
			old.State = metapb.ZBufState_ZBuf_Disconnected
			new = proto.Clone(old).(*metapb.ZBuf)
			return
		}
	}

	zbufutil.SetState(old, new.GetState())
	new.State = old.GetState()

	if len(new.GetAddress()) == 0 {
		new.Address = make([]string, len(old.GetAddress()))
		copy(new.Address, old.GetAddress())
	}
	if len(new.SupportedVersions) == 0 {
		new.SupportedVersions = make([]uint32, len(old.GetSupportedVersions()))
		copy(new.SupportedVersions, old.GetSupportedVersions())
	}

	for id, oldDisk := range old.GetDisks() {
		newDisk, ok := new.GetDisks()[id]
		// Remain "disappeared" disk and set it broken.
		//
		// It may caused by file system silent data corruption.
		// Details: https://github.com/zaibyte/zbuf/issues/280
		if !ok {
			new.GetDisks()[id] = proto.Clone(oldDisk).(*metapb.Disk)
			new.Disks[id].State = metapb.DiskState_Disk_Broken
			continue
		}

		vdisk.SetState(oldDisk, newDisk.GetState())
		newDisk.State = oldDisk.GetState()
	}
}
