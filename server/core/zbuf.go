package core

import (
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

type ZBufsInfo struct {
	zbufs map[uint32]*ZBufInfo
}

// ZBufInfo contains information about a ZBuf instance.
type ZBufInfo struct {
	meta  *metapb.ZBuf
	disks map[uint32]*metapb.Disk
}

func NewZBufsInfo() *ZBufsInfo {
	return &ZBufsInfo{zbufs: make(map[uint32]*ZBufInfo)}
}
