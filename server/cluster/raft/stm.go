package raft

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sort"

	"g.tesamc.com/IT/zaipkg/vdisk"
	"g.tesamc.com/IT/zaipkg/zbufutil"

	"g.tesamc.com/IT/zaipkg/extutil"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zproto/pkg/metapb"
	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"github.com/gogo/protobuf/proto"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"github.com/templexxx/tsc"
)

// STM implements IStateMachine, a standard state machine which supports concurrency under RWMutex protection.
type STM struct {
	// Protobuf has a hard limit of 2GB, enough for Keeper STM.
	// Using protobuf helping to make snapshot easier :D
	*stmpb.STM
}

func NewSTM(clusterID, nodeID uint64) sm.IStateMachine {

	return &STM{
		&stmpb.STM{
			ClusterId: clusterID,
			NodeId:    nodeID,

			Keepers:  make(map[uint64]string),
			Zbufs:    make(map[uint32]*metapb.ZBuf),
			Groups:   make(map[uint32]*metapb.Group),
			Clones:   make(map[uint64]uint32),
			Offlines: make(map[uint64]*metapb.OfflineJob),

			// All ids start from 1, for checking non-nil value easier.
			Version:    1,
			NextDiskId: 1,
			NextJobId:  1,
		},
	}
}

func (s *STM) Update(bytes []byte) (sm.Result, error) {

	var ret sm.Result
	exp := new(stmpb.Expression)
	err := exp.Unmarshal(bytes)
	if err != nil {
		return ret, xerrors.WithMessage(orpc.ErrInternalServer, fmt.Sprintf("invalid update cmd: %s", err.Error()))
	}

	scope := exp.GetScope()
	method := exp.GetMethod()

	switch scope {
	case ScopeKeeper:
		switch method {
		case MethodKeeperAdd:
		case MethodKeeperRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeZbuf:
		switch method {
		case MethodZbufPut:
		case MethodZbufOffline:
		case MethodZbufRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeGroup:
		switch method {
		case MethodGroupCollapseRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeDisk:
		switch method {
		case MethodDiskRemove:
		case MethodDiskOffline:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeDiskID:
		switch method {
		case MethodDiskIDAllocate:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeExtent:
		switch method {
		case MethodExtentPut:
		case MethodExtentAdd:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	}

	return sm.Result{Value: cluster.StmNotImplemented}, nil
}

func (s *STM) Lookup(i interface{}) (interface{}, error) {
	exp := i.(stmpb.Expression)

	scope := exp.GetScope()
	method := exp.GetMethod()

	switch scope {
	case
	case ScopeKeeper:
		switch method {
		case MethodKeeperAdd:
		case MethodKeeperRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeZbuf:
		switch method {
		case MethodZbufPut:
		case MethodZbufOffline:
		case MethodZbufRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeGroup:
		switch method {
		case MethodGroupCollapseRemove:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeDisk:
		switch method {
		case MethodDiskRemove:
		case MethodDiskOffline:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeDiskID:
		switch method {
		case MethodDiskIDAllocate:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	case ScopeExtent:
		switch method {
		case MethodExtentPut:
		case MethodExtentAdd:
		default:
			return sm.Result{Value: cluster.StmNotImplemented}, nil
		}
	}

	return sm.Result{Value: cluster.StmNotImplemented}, nil
}

func (s *STM) SaveSnapshot(writer io.Writer, collection sm.ISnapshotFileCollection, i <-chan struct{}) error {
	panic("implement me")
}

func (s *STM) RecoverFromSnapshot(reader io.Reader, files []sm.SnapshotFile, i <-chan struct{}) error {
	panic("implement me")
}

func (s *STM) Close() error {
	return nil
}

// Scopes in stmpb.Expression.
const (
	ScopeVersion = iota
	ScopeKeeper
	ScopeZbuf
	ScopeGroup
	ScopeDisk
	ScopeDiskID
	ScopeExtent
	ScopeOffline
)

const (
	MethodVersionGet = iota
)

func (s *STM) getVersion(_exp *stmpb.Expression) (interface{}, error) {
	return s.GetVersion(), nil
}

const (
	MethodKeeperAdd = iota
	MethodKeeperGet
	MethodKeeperRemove
)

func (s *STM) addKeeper(exp *stmpb.Expression) (sm.Result, error) {
	nodeID := binary.LittleEndian.Uint64(exp.GetKey())
	addr := string(exp.GetValue())

	s.Keepers[nodeID] = addr
	return sm.Result{Value: cluster.StmApplied}, nil
}

func (s *STM) getKeeper(_exp *stmpb.Expression) (interface{}, error) {

	ret := make(map[uint64]string)
	for id, addr := range s.Keepers {
		ret[id] = addr
	}
	return ret, nil
}

func (s *STM) removeKeeper(exp *stmpb.Expression) (sm.Result, error) {

	nodeID := binary.LittleEndian.Uint64(exp.GetKey())
	delete(s.Keepers, nodeID)
	return sm.Result{Value: cluster.StmApplied}, nil
}

const (
	MethodZbufGet = iota
	MethodZbufPut
	MethodZbufOffline
	MethodZbufRemove
)

func (s *STM) putZbuf(exp *stmpb.Expression) (sm.Result, error) {
	id := binary.LittleEndian.Uint32(exp.GetKey())
	zbuf := new(metapb.ZBuf)
	err := zbuf.Unmarshal(exp.GetValue())
	if err != nil {
		return sm.Result{}, xerrors.WithMessage(orpc.ErrInternalServer,
			fmt.Sprintf("invalid zbuf: %s", err.Error()))
	}

	old, ok := s.Zbufs[id]
	if ok {
		UpdateZBuf(old, zbuf)
	}
	zbuf.LastHeartbeat = tsc.UnixNano()

	s.Zbufs[id] = zbuf

	return sm.Result{Value: cluster.StmApplied}, nil
}

// UpdateZBuf updates old zbuf state & its disks' states by new one.
// Call it before changing zbuf in statemachine, avoiding polluting zbuf meta,
// because the inconsistency may happen between zbuf server & keeper's stm.
// The final states will be updated in both of old & new one.
//
// UpdateZbuf will only updates the elements which new one has.
// If doesn't have, elements in old one will be copied into new one.
func UpdateZBuf(old *metapb.ZBuf, newZ *metapb.ZBuf) {

	(*zbufutil.SyncMeta)(old).SetState(newZ.GetState())
	newZ.State = old.GetState()

	for id, disk := range old.GetDisks() {
		ndisk, ok := newZ.GetDisks()[id]
		// Remain "disappeared" disk until we send to remove order to STM.
		// It may caused by file system silent data corruption, we could find it by I/O soon or later.
		if !ok {
			newZ.GetDisks()[id] = proto.Clone(disk).(*metapb.Disk)
			continue
		}

		(*vdisk.SyncMeta)(disk).SetState(ndisk.GetState())
		ndisk.State = disk.GetState()
	}

	// Other elements must be existed in new one.
	if newZ.GetSupportedVersions() == nil {
		copy(newZ.SupportedVersions, old.SupportedVersions)
	}
}

func (s *STM) removeZbuf(exp *stmpb.Expression) (sm.Result, error) {
	id := binary.LittleEndian.Uint32(exp.GetKey())

	delete(s.Zbufs, id)
	return sm.Result{Value: cluster.StmApplied}, nil
}

// getZbuf provides abilities of getting single/all zbufs.
func (s *STM) getZbuf(exp *stmpb.Expression) (interface{}, error) {

	var id uint32
	if exp.GetKey() != nil {
		id = binary.LittleEndian.Uint32(exp.GetKey())
	}
	if id != 0 {
		ret := proto.Clone(s.Zbufs[id]).(*metapb.ZBuf)
		return ret, nil
	}

	ret := make([]*metapb.ZBuf, 0, len(s.Zbufs))
	for _, zb := range s.Zbufs {
		ret = append(ret, proto.Clone(zb).(*metapb.ZBuf))
	}
	return ret, nil
}

const (
	MethodGroupGet = iota
	MethodGroupWritable
	MethodGroupCollapse
	MethodGroupCollapseRemove
)

func (s *STM) getGroup(exp *stmpb.Expression) (interface{}, error) {
	var id uint32
	if exp.GetKey() != nil {
		id = binary.LittleEndian.Uint32(exp.GetKey())
	}
	if id != 0 {
		ret := proto.Clone(s.Groups[id]).(*metapb.Group)
		return ret, nil
	}

	ret := make([]*metapb.Group, 0, len(s.Zbufs))
	for _, zb := range s.Groups {
		ret = append(ret, proto.Clone(zb).(*metapb.Group))
	}
	return ret, nil
}

// genNextGroupID generates next avail group id.
func (s *STM) genNextGroupID() (uint32, error) {

	var id uint32
	for i := 1; i < math.MaxUint16; i++ {
		if _, ok := s.Groups[uint32(i)]; ok {
			continue
		}
		id = uint32(i)
		return id, nil
	}
	return 0, xerrors.WithMessage(orpc.ErrBoxFull, "group_id run out of")
}

func (s *STM) getGroupWritable(exp *stmpb.Expression) (interface{}, error) {

	cnt := make(map[uint64]uint32)

	key := exp.GetKey()
	i := len(key) / 12

	for j := 0; j < i; j++ {
		attr := binary.LittleEndian.Uint64(key[j*12 : j*12+8])
		c := binary.LittleEndian.Uint32(key[i*12+8 : i*12+12])
		cnt[attr] = c
	}

	ret := make(map[uint64]*metapb.Groups)
	for k, c := range cnt {
		ret[k] = new(metapb.Groups)
		ret[k].Groups = make([]*metapb.Group, 0, c)
	}

	for _, g := range s.Groups {
		if g.GetState() != metapb.GroupState_Group_ReadWrite {
			continue
		}
		attr := config.MakeGroupAttr(g.GetVersion(), uint32(g.GetPreferDisk()))
		if _, ok := cnt[attr]; ok {

			ret[attr].Groups = append(ret[attr].Groups, proto.Clone(g).(*metapb.Group))
		}
	}

	for attr, r := range ret {
		sort.Sort(groups(r.Groups))
		c := int(cnt[attr])
		n := c
		if c > len(r.Groups) {
			n = len(r.Groups)
		}
		gs := r.Groups[:n]
		r.Groups = gs
	}

	return ret, nil
}

type groups []*metapb.Group

func (g groups) Len() int {
	return len(g)
}

func (g groups) Less(i, j int) bool {
	if g[i].Avail > g[j].Avail {
		return true
	}
	return false
}

func (g groups) Swap(i, j int) {
	g[i], g[j] = g[j], g[i]
}

const (
	MethodDiskRemove = iota
	MethodDiskOffline
)

func (s *STM) removeDisk(exp *stmpb.Expression) (sm.Result, error) {
	zbufID := binary.LittleEndian.Uint32(exp.GetKey()[:4])
	diskID := binary.LittleEndian.Uint32(exp.GetKey()[4:8])

	delete(s.Zbufs[zbufID].GetDisks(), diskID)
	return sm.Result{Value: cluster.StmApplied}, nil
}

const (
	MethodDiskIDAllocate = iota
)

func (s *STM) allocateDiskID(_exp *stmpb.Expression) (sm.Result, error) {
	defer func() {
		s.NextDiskId++
	}()
	return sm.Result{Value: uint64(s.NextDiskId)}, nil
}

const (
	MethodExtentGet = iota
	MethodExtentPut
	MethodExtentAdd
)

func (s *STM) getExtent(exp *stmpb.Expression) (interface{}, error) {

	key := exp.GetKey()
	instanceID := binary.LittleEndian.Uint32(key[:4])
	diskID := binary.LittleEndian.Uint32(key[4:8])
	extID := binary.LittleEndian.Uint32(key[8:12])

	if extID != 0 {
		return []*metapb.Extent{proto.Clone(s.Extents[extID]).(*metapb.Extent)}, nil
	}

	var ret []*metapb.Extent
	if diskID != 0 {
		ret = make([]*metapb.Extent, 0, 64) // 256 is big enough for a disk.
		for _, ext := range s.Extents {
			if ext.DiskId == diskID {
				ret = append(ret, proto.Clone(ext).(*metapb.Extent))
			}
		}
		return ret, nil
	}
	if instanceID != 0 {
		ret = make([]*metapb.Extent, 0, 256) // 256 is big enough for a zbuf server.
		for _, ext := range s.Extents {
			if ext.InstanceId == instanceID {
				ret = append(ret, proto.Clone(ext).(*metapb.Extent))
			}
		}
		return ret, nil
	}

	ret = make([]*metapb.Extent, 0, 2048) // 2048 is a good start for all extents.
	for _, ext := range s.Extents {
		ret = append(ret, proto.Clone(ext).(*metapb.Extent))
	}

	return ret, nil
}

// putExtent updates existed extent.
func (s *STM) putExtent(exp *stmpb.Expression) (sm.Result, error) {
	exts := new(metapb.Extents)
	err := exts.Unmarshal(exp.GetValue())
	if err != nil {
		return sm.Result{}, xerrors.WithMessage(orpc.ErrInternalServer,
			fmt.Sprintf("invalid extent: %s", err.Error()))
	}

	s.doPutExtents(exts.GetExts())

	return sm.Result{Value: cluster.StmApplied}, nil
}

func (s *STM) doPutExtents(exts []*metapb.Extent) {

	for _, ext := range exts {
		extID := ext.GetId()

		if old, ok := s.Extents[extID]; ok {
			_, groupSealed, _ := (*extutil.SyncExt)(old).SetState(ext.State)
			ext.State = old.GetState()
			ext.PreferDisk = old.GetPreferDisk() // There maybe no preferDisk from heartbeat.
			s.Extents[extID] = proto.Clone(ext).(*metapb.Extent)
			if ext.Avail < s.Groups[uint32(uid.GetGroupID(extID))].GetAvail() {
				s.Groups[uint32(uid.GetGroupID(extID))].Avail = ext.Avail
			}
			if groupSealed {
				s.Groups[uint32(uid.GetGroupID(extID))].State = metapb.GroupState_Group_Sealed
			}
		} else {
			continue // Just ignore non-existed extent.
		}
	}
}

func (s *STM) addExtents(exp *stmpb.Expression) (sm.Result, error) {
	if s.GetVersion() != exp.GetVersion() {
		return sm.Result{Value: cluster.StmRejected}, nil
	}
	defer func() {
		s.Version++
	}()

	exts := new(metapb.Extents)
	err := exts.Unmarshal(exp.GetValue())
	if err != nil {
		return sm.Result{}, xerrors.WithMessage(orpc.ErrInternalServer,
			fmt.Sprintf("invalid extent: %s", err.Error()))
	}

	s.doAddExtents(exts.GetExts())

	return sm.Result{Value: cluster.StmApplied}, nil
}

func (s *STM) doAddExtents(exts []*metapb.Extent) {

	for _, ext := range exts {
		groupID := ext.GetId() // Extent waiting for adding should get its id inside STM.
		group, ok := s.Groups[groupID]
		if !ok {
			group = &metapb.Group{
				Version:    ext.GetVersion(),
				Id:         groupID,
				Exts:       make(map[uint32]*metapb.Extent),
				State:      metapb.GroupState_Group_ReadWrite,
				PreferDisk: ext.GetPreferDisk(),
				Avail:      ext.GetAvail(),
			}
		}

		var extID uint32
		for i := uint16(0); i <= 32768; i++ { // There maybe temp extents in a group caused by clone jobs(the dst keep being broken), but won't that many :D

			extID = uid.MakeExtID(uint16(groupID), i)
			if has := group.Exts[extID]; has {
				continue
			} else {
				break
			}
		}
		ext.Id = extID
		s.Extents[extID] = proto.Clone(ext).(*metapb.Extent)
		group.Exts[extID] = true
	}
}

func (s *STM) removeExtent(exp *stmpb.Expression) (sm.Result, error) {

	key := exp.GetKey()
	ids := make([]uint32, len(key)/4)
	for i := range ids {
		ids[i] = binary.LittleEndian.Uint32(key[i*4 : i*4+4])
	}

	for _, id := range ids {
		delete(s.Extents, id)
		gid := uid.GetGroupID(id)
		delete(s.Groups[uint32(gid)].Exts, id)
	}

	return sm.Result{Value: cluster.StmApplied}, nil
}

const (
	MethodOfflineGet = iota
)

// TODO stm binary order encoding/decoding
