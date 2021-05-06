package cluster

import (
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type Cluster interface {
	Start() error
	Stop()

	GetID() uint64

	ZBufer
	Grouper
	Heartbeater
}

type ZBufer interface {
	GetAllZBufs() ([]*metapb.ZBuf, error)
	GetZBuf(id uint32) (*metapb.ZBuf, error)
}

type Grouper interface {
	GetAllGroups() ([]*keeperpb.Group, error)
	GetGroup(id uint32) (*keeperpb.Group, error)
}

type Heartbeater interface {
	HandleZBufHeartbeat(req *keeperpb.ZBufHeartbeatRequest) error
	HandleExtentHeartbeat(req *keeperpb.ExtentHeartbeatRequest) error
}
