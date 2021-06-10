package xheartbeat

import (
	"context"

	"github.com/templexxx/tsc"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// HandleZBuf handles ZBuf heartbeat.
//
// The IOPS & loading won't be high, there is no need to make effort on the performance in present.
//
// The state return by this function could be nil when there is no error, zbuf should handle this case.
func HandleZBuf(ctx context.Context, zbuf *metapb.ZBuf, c cluster.Cluster) (*keeperpb.ZBufStateResponse, error) {

	zbuf.LastHeartbeat = tsc.UnixNano()

	return c.PutZBuf(ctx, zbuf)
}
