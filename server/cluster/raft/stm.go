package raft

import (
	"io"

	"g.tesamc.com/IT/keeper/server/core"

	"github.com/lni/dragonboat/v3/statemachine"
)

// STM implements IStateMachine, a standard state machine which supports concurrency under RWMutex protection.
type STM struct {
	clusterID uint64
	nodeID    uint64

	zbox *core.ZBox
}

func NewSTM(boxID uint32, clusterID, nodeID uint64) statemachine.IStateMachine {
	return &STM{
		clusterID: clusterID,
		nodeID:    nodeID,
		zbox:      core.NewZBox(boxID),
	}
}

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
