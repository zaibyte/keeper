package cluster

import "g.tesamc.com/IT/zproto/pkg/metapb"

type Cluster interface {
	Start() error
	Stop()
	ZBufer
}

type ZBufer interface {
	GetZBufs() []*metapb.ZBuf
	GetZBuf(id uint32) *metapb.ZBuf
}
