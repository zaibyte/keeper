package server

import (
	"context"
	"sync"
	"sync/atomic"

	"g.tesamc.com/IT/keeper/pkg/randring"
	"g.tesamc.com/IT/zaipkg/uid"

	"g.tesamc.com/IT/keeper/pkg/zbuf"

	"g.tesamc.com/IT/keeper/server/cluster"
)

// DelQueue provides the ability to delete objects in async way.
type DelQueue interface {
	// Push adds oids to DelQueue.
	Push(oids []uint64)

	// Do does deletion in background.
	Do()

	// Close releases resource.
	Close()
}

// DelQueueFast implements DelQueue.
// It may lost some of oids waiting for deleting when queue is full but fast.
type DelQueueFast struct {
	wg  *sync.WaitGroup
	ctx context.Context

	groupPendingCnt sync.Map // group_id:int64
	groupPending    sync.Map // group_id: *randring.U64Ring

	job chan uint32 // Notify Do to delete oids in group pending. Value is group_id.

	cluster cluster.Cluster

	zc zbuf.Client
}

// NewDelQueueFast creates a DelQueueFast.
func NewDelQueueFast(ctx context.Context, wg *sync.WaitGroup, cluster cluster.Cluster) DelQueue {
	return &DelQueueFast{
		wg:  wg,
		ctx: ctx,

		cluster: cluster,

		zc: zbuf.NewDelClient(cluster),
	}
}

func (d *DelQueueFast) Push(oids []uint64) {

	for _, oid := range oids {
		gid := uid.GetGroupIDFromOID(oid)
		v, ok := d.groupPendingCnt.Load(gid)
		if !ok {
			d.groupPendingCnt.Store(gid, int64(1))
			rr := randring.New(13)
			d.groupPending.Store(gid, rr)
		}
		vv := v.(int64)
		atomic.AddInt64(&vv, 1)

		rv, _ := d.groupPending.Load(gid)
		rr := rv.(*randring.U64Ring)
		rr.Push(oid)
	}
}

func (d *DelQueueFast) Do() {
	d.wg.Add(1)
	defer d.wg.Done()

	ctx, cancel := context.WithCancel(d.ctx)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			return
		default:

		}
	}
}

func (d *DelQueueFast) Close() {
	panic("implement me")
}
