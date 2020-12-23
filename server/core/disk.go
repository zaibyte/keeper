package core

import "g.tesamc.com/IT/zproto/pkg/metapb"

type DiskInfo struct {
	InstanceID uint32 // For getting instance which disk belong to directly.
	metapb.Disk
}
