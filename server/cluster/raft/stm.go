package raft

import (
	"io"

	"g.tesamc.com/IT/zproto/pkg/metapb"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"github.com/lni/dragonboat/v3/statemachine"
)

// STM implements IStateMachine, a standard state machine which supports concurrency under RWMutex protection.
type STM struct {
	// Protobuf has a hard limit of 2GB, enough for Keeper STM.
	// Using protobuf helping to make snapshot easier :D
	*stmpb.STM
}

func NewSTM(clusterID, nodeID uint64) statemachine.IStateMachine {
	return &STM{
		&stmpb.STM{
			ClusterId: clusterID,
			NodeId:    nodeID,
			Members:   make(map[uint64]string),
			Zbufs:     make(map[uint32]*metapb.ZBuf),
			Groups:    make(map[uint32]*metapb.Group),
			Extents:   make(map[uint32]*metapb.Extent),
			Clones:    make(map[uint64]*metapb.CloneJob),
			Offlines:  make(map[uint64]*metapb.OfflineJob),
			// All ids start from 1, for checking non-nil value easier.
			Version:     1,
			NextDiskId:  1,
			NextGroupId: 1,
			NextJobId:   1,
		},
	}
}

// Scopes in stmpb.Expression.
const (
	ScopeVersion = iota
	ScopeMember
	ScopeZbuf
	ScopeGroup
	ScopeGroupID
	ScopeDisk
	ScopeDiskID
	ScopeClone
	ScopeCloneJobID
	ScopeExtent
)

const (
	MethodMemberAdd = iota
	MethodMemberGet
)

const (
	MethodZbufGet = iota
	MethodZbufPut
	MethodZbufRemove
)

const (
	MethodGroupGet = iota
	MethodGroupPut
	MethodGroupsPut
	MethodGroupWritable
)

const (
	MethodDiskRemove = iota
)

const (
	MethodExtentGet = iota
	MethodExtentPut
	MethodExtentAdd
)

func (s *STM) Update(bytes []byte) (statemachine.Result, error) {
	panic("implement me")
}

func (s *STM) Lookup(i interface{}) (interface{}, error) {
	panic("implement me")
}

func (s *STM) SaveSnapshot(writer io.Writer, collection statemachine.ISnapshotFileCollection, i <-chan struct{}) error {
	panic("implement me")
}

func (s *STM) RecoverFromSnapshot(reader io.Reader, files []statemachine.SnapshotFile, i <-chan struct{}) error {
	panic("implement me")
}

func (s *STM) Close() error {
	panic("implement me")
}

// TODO stm binary order encoding/decoding
