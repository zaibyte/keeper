package groupmgr

import (
	"errors"
	"sync/atomic"
)

const (
	groupIDStart = 1
	maxGroupID   = (1 << 20) - 1
)

type GroupMgr struct {
	GroupID uint32
}

func New() *GroupMgr {
	return &GroupMgr{GroupID: groupIDStart}
}

var ErrOutOfGroup = errors.New("no more group can be made in this box")

func (g *GroupMgr) Next() (uint32, error) {
	id := atomic.AddUint32(&g.GroupID, 1)
	if id > maxGroupID {
		return 0, ErrOutOfGroup
	}
	return id, nil
}
