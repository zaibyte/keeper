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
	GetZBufs() []*metapb.ZBuf
	GetZBuf(id uint32) *metapb.ZBuf
}

type Grouper interface {
	GetGroup(id uint32) *keeperpb.Group
	GetGroups() map[uint32]*keeperpb.Group
}

type Heartbeater interface {
	HandleZBufHeartbeat(req *keeperpb.ZBufHeartbeatRequest) error
	HandleExtentHeartbeat(req *keeperpb.ExtentHeartbeatRequest) error
}
