package zbuf

import (
	"context"
	"fmt"
	"sync"
	"time"

	"g.tesamc.com/IT/zaipkg/orpc/otcp"

	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/xerrors"

	"g.tesamc.com/IT/zaipkg/uid"

	"g.tesamc.com/IT/keeper/server/cluster"
)

// DelClient implements Client Deletion.
// Others are Nop.
type DelClient struct {
	cluster cluster.Cluster
	orpcc   sync.Map // addr:orpc.Client
}

func (c *DelClient) PutObj(reqid uint64, oid uint64, objData []byte, timeout time.Duration) error {
	return nil
}

func (c *DelClient) GetObj(reqid uint64, oid uint64, objData []byte, isClone bool, timeout time.Duration) error {
	return nil
}

func (c *DelClient) DeleteObj(reqid uint64, oid uint64, timeout time.Duration) error {

	groupID := uid.GetGroupIDFromOID(oid)

	group, err := c.cluster.GetGroup(context.Background(), groupID)
	if err != nil {
		return err
	}

	exts := group.GetExts()
	if exts == nil {
		return xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("group: %d has no extent", groupID))
	}

	return nil
}

func (c *DelClient) DeleteBatch(reqid uint64, oids []uint64, timeout time.Duration) error {
	panic("implement me")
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
