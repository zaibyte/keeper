package server

import (
	"context"
	"sync"

	"g.tesamc.com/IT/keeper/server/cluster"
)

// DelQueue provides the ability to delete objects in async way.
type DelQueue interface {
	// Push adds oids to DelQueue.
	Push(oids []uint64)

	// Do does deletion in background.
	Do()
}

// DelQueueFast implements DelQueue.
// It may lost some of oids waiting for deleting when queue is full but fast.
type DelQueueFast struct {
	wg  *sync.WaitGroup
	ctx context.Context

	groupPendingCnt sync.Map // group_id:int64
	groupPending    sync.Map // group_id: *randring.U64Ring

	job chan uint32 // Notify Do to delete oids in group pending.

	cluster cluster.Cluster
}

func NewDelQueueFast(ctx context.Context, wg *sync.WaitGroup) DelQueue {
	return &DelQueueFast{
		wg:  wg,
		ctx: ctx,
	}
}

func (d *DelQueueFast) Push(oids []uint64) {
	panic("implement me")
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
