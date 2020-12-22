package core

import "g.tesamc.com/IT/zproto/pkg/metapb"

type ExtentInfo struct {
	GroupID    uint32
	SeqID      uint16
	InstanceID uint32
	DiskID     uint32
	Version    uint16
	State      metapb.ExtentState
}
