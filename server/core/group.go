package core

import (
	"errors"
	"sync/atomic"
)

type GroupsInfo struct {
	NextID uint32
}

func NewGroupsInfo() *GroupsInfo {
	return &GroupsInfo{} // It will be reconstructed by Raft, don't set any value at starting.
}

const (
	groupIDStart = 1
	maxGroupID   = (1 << 20) - 1
)

var ErrOutOfGroup = errors.New("no more group can be made in this box")

func (g *GroupsInfo) GetNextID() (uint32, error) {
	id := atomic.AddUint32(&g.NextID, 1)
	if id > maxGroupID {
		return 0, ErrOutOfGroup
	}
	return id, nil
}
