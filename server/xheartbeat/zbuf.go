package xheartbeat

import (
	"context"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// HandleZBuf handles ZBuf heartbeat.
//
// The IOPS & loading won't be high, there is no need to make effort on the performance in present.
func HandleZBuf(ctx context.Context, zbuf *metapb.ZBuf, c cluster.Cluster) (*keeperpb.ZBufStateResponse, error) {
	err := c.PutZBuf(ctx, zbuf)
	if err != nil {
		return nil, err
	}

	newZ, err := c.GetZBuf(ctx, zbuf.GetId())
	if err != nil {
		return nil, err
	}

	dss := make(map[uint32]metapb.DiskState)
	for id, disk := range newZ.Disks {
		dss[id] = disk.GetState()
	}

	return &keeperpb.ZBufStateResponse{
		State:      newZ.GetState(),
		DiskStates: dss,
	}, nil
}
