package stm

import (
	"io"
	"sync"

	"github.com/lni/dragonboat/v3/statemachine"
)

// STM implements IStateMachine, a standard state machine which supports concurrency under RWMutex protection.
type STM struct {
	mu *sync.RWMutex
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
