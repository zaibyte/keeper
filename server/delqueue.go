package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/zaipkg/xlog"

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
}

// DelQueueFast implements DelQueue.
// It may lost some of oids waiting for deleting when queue is full but fast.
type DelQueueFast struct {
	wg  *sync.WaitGroup
	ctx context.Context

	groupPendingCnt sync.Map // group_id:int64
	groupPending    sync.Map // group_id: *randring.U64Ring

	jobs chan delJob // Notify Do to delete oids in group pending. Value is group_id.

	cluster cluster.Cluster

	zc zbuf.Client
}

type delJob struct {
	gid uint32
	cnt int64
}

// NewDelQueueFast creates a DelQueueFast.
func NewDelQueueFast(ctx context.Context, wg *sync.WaitGroup, cluster cluster.Cluster) DelQueue {
	return &DelQueueFast{
		wg:  wg,
		ctx: ctx,

		cluster: cluster,

		jobs: make(chan delJob, 256),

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
		cnt := atomic.AddInt64(&vv, 1)
		rv, _ := d.groupPending.Load(gid)
		rr := rv.(*randring.U64Ring)
		rr.Push(oid)

		if cnt >= 1024 {
			d.jobs <- delJob{
				gid: gid,
				cnt: cnt,
			}
		}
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
		case job := <-d.jobs:

			oids := make([]uint64, 0, job.cnt)
			rv, _ := d.groupPending.Load(job.gid)
			rr := rv.(*randring.U64Ring)
			for i := 0; i < int(job.cnt); i++ {
				oid, ok := rr.TryPop()
				if !ok {
					break
				}
				oids = append(oids, oid)
			}

			reqid := uid.MakeReqID()
			err := d.zc.DeleteBatch(reqid, oids, 3*time.Second)
			if err != nil {
				xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed in Do loop for gid: %d, cnt: %d: %s", job.gid, job.cnt, err.Error()))
			}

		}
	}
}
