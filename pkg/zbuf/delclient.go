package zbuf

import (
	"context"
	"fmt"
	"sync"
	"time"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/orpc/otcp"
	"g.tesamc.com/IT/zaipkg/uid"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xmath/xrand"
)

// DelClient implements Client Deletion.
// Others are Nop.
type DelClient struct {
	cluster cluster.Cluster
	orpcc   sync.Map // addr:orpc.Client
}

func NewDelClient(c cluster.Cluster) *DelClient {
	return &DelClient{
		cluster: c,
	}
}

func (c *DelClient) PutObj(reqid uint64, oid uint64, objData []byte, timeout time.Duration) error {
	return nil
}

func (c *DelClient) GetObj(reqid uint64, oid uint64, objData []byte, isClone bool, timeout time.Duration) error {
	return nil
}

// DeleteObj deletes one object by its oid.
// It ignores error in the deletion process.
// The invoker could log the returned error, then ignore unless invoker has way to retry.
func (c *DelClient) DeleteObj(reqid uint64, oid uint64, timeout time.Duration) error {

	groupID := uid.GetGroupIDFromOID(oid)

	group, err := c.cluster.GetGroup(context.Background(), groupID)
	if err != nil {
		return err
	}

	exts := group.GetExts()
	if exts == nil {
		err = xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("group: %d has no extent", groupID))
		xlog.WarnID(reqid, err.Error())
		return nil // Group maybe removed caused by collapse.
	}

	for _, ext := range exts {
		zb, err2 := c.cluster.GetZBuf(context.Background(), ext.InstanceId)
		if err2 != nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: get zbuf for ins: %d", ext.InstanceId))
			continue
		}

		var oc orpc.Client
		addrs := zb.GetAddress()
		for i := 0; i < len(addrs); i++ {
			addr := addrs[xrand.Int63n(int64(len(addrs)))]
			if oc, err = c.getOrCreateOClient(addr); err != nil {
				continue
			}
		}
		if oc == nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: all address for ins: %d collapse", ext.InstanceId))
			continue
		}

		err = oc.DeleteObj(reqid, oid, ext.GetId(), timeout)
		if err != nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: %s", err.Error()))
			continue
		}
	}

	return nil
}

// DeleteBatch deletes multi objects by their oids.
// It ignores error in the deletion process.
// The invoker could log the returned error, then ignore unless invoker has way to retry.
// It's not a wise idea that keeping retry delete batch, because the network & disk I/O is high.
// (big block will be transferred through network and in ext.v1 we will flush down the block to disk
// first without checking).
//
// Warn:
// 1. All oids must be in the same group.
// 2. len(oids) must be <= 8192
func (c *DelClient) DeleteBatch(reqid uint64, oids []uint64, timeout time.Duration) error {
	groupID := uid.GetGroupIDFromOID(oids[0])

	group, err := c.cluster.GetGroup(context.Background(), groupID)
	if err != nil {
		return err
	}

	exts := group.GetExts()
	if exts == nil {
		return xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("group: %d has no extent", groupID))
	}

	for _, ext := range exts {
		zb, err2 := c.cluster.GetZBuf(context.Background(), ext.InstanceId)
		if err2 != nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: get zbuf for ins: %d", ext.InstanceId))
			continue
		}

		var oc orpc.Client
		addrs := zb.GetAddress()
		for i := 0; i < len(addrs); i++ {
			addr := addrs[xrand.Int63n(int64(len(addrs)))]
			if oc, err = c.getOrCreateOClient(addr); err != nil {
				continue
			}
		}
		if oc == nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: all address for ins: %d collapse", ext.InstanceId))
			continue
		}

		err = oc.DeleteBatch(reqid, oids, ext.GetId(), timeout)
		if err != nil {
			xlog.WarnID(reqid, fmt.Sprintf("keeper.del failed: %s", err.Error()))
			continue
		}
	}

	return nil
}

func (c *DelClient) getOrCreateOClient(addr string) (orpc.Client, error) {

	oc, ok := c.orpcc.Load(addr)
	if ok {
		return oc.(orpc.Client), nil
	}

	tc := otcp.NewClient(addr)
	err := tc.Start()
	if err != nil {
		return nil, err
	}

	if old, ok2 := c.orpcc.Load(addr); ok2 { // Check again, reducing the chance of leaking.
		tc.Close(nil)
		return old.(orpc.Client), nil
	}
	c.orpcc.Store(addr, tc)
	return tc, nil
}
