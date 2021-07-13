package client

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/keeper/pkg/config"
	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zaipkg/randring"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xmath/xrand"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/templexxx/tsc"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	defaultTimeout        = 3 * time.Second
	dialTimeout           = 3 * time.Second
	updateMemberTimeout   = time.Second // Use a shorter timeout to recover faster from network isolation.
	maxInitClusterRetries = 100
)

// fclient implements Client based on baseClient.
type fclient struct {
	*baseClient

	cfg Config

	// delRing is deletion ring buffer for reducing the loading of remote Keeper server.
	delRing *randring.U64Ring

	// See lastGroupCheck, similar usage for zBufs.
	lastZBufCheck int64
	zBufs         sync.Map // instance_id: *metapb.ZBuf

	// lastGroupCheck unix nano timestamp when we request groups last time,
	// if it's too close to now, we won't request keeper server if there is no wanted group.
	lastGroupCheck int64
	// All objects <= 128KB will be uploaded to NVMe devices.
	// And other objects will be uploaded to NVMe devices by these ratios.
	nvmeRatios     sync.Map     // version:ratio [0, 100], writable capacity ratio of NVMe devices in this box.
	fatigues       sync.Map     // group_id:fatigues (float64)
	writableGroups atomic.Value // []uint32, group_id collection.
	groups         sync.Map     // group_id: *metapb.Group

	// PutPolicies maybe changed after keeper servers started.
	// TODO put policy is raw in present, support it after it's getting well enough.
	// putPolicies unsafe.Pointer // *config.PutPolicies

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func (c *fclient) GetBoxID() uint64 {
	return c.boxID
}

const (
	DefaultUpdateZBufInterval = 128 * time.Second
	// DefaultUpdateGroupsInterval is the interval of each request to Keeper to get the newest groups.
	DefaultUpdateGroupsInterval = 32 * time.Second
)

type Config struct {
	BoxID      uint64
	InstanceID string

	ZBufsInterval  time.Duration
	GroupsInterval time.Duration
}

// NewFC creates a Keeper FClient.
func NewFC(cfg Config, keeperAddrs []string, opts ...ClientOption) (FClient, error) {
	return NewFCWithContext(cfg, context.Background(), keeperAddrs, opts...)
}

var _fc FClient = new(fclient)

// NewFCWithContext creates a Keeper fclient with context.
func NewFCWithContext(cfg Config, ctx context.Context, keeperAddrs []string, opts ...ClientOption) (*fclient, error) {
	xlog.Infof("[keeper] create keeper fclient with endpoints: %s", strings.Join(keeperAddrs, ","))

	xrand.Seed(tsc.UnixNano())

	base, err := newBaseClient(ctx, cfg.BoxID, cfg.InstanceID, keeperAddrs, opts...)
	if err != nil {
		return nil, err
	}
	c := &fclient{
		cfg:        cfg,
		baseClient: base,
		delRing:    randring.New(18), // 2^18 * 8B = 2MB. Enough for holding deletion.
	}

	c.adjustConfig()

	// Init at starting.
	c.updateZBufs(ctx)
	c.updateGroups(ctx)

	c.wg.Add(2)
	go c.locationUpdateLoop()
	go c.delLoop()

	return c, nil
}

func (c *fclient) adjustConfig() {
	if c.cfg.ZBufsInterval == 0 {
		c.cfg.ZBufsInterval = DefaultUpdateZBufInterval
	}
	if c.cfg.GroupsInterval == 0 {
		c.cfg.GroupsInterval = DefaultUpdateGroupsInterval
	}
}

func (c *fclient) updateZBufs(ctx context.Context) {

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req := &keeperpb.GetZBufsRequest{
		Header: c.requestHeader(),
		State:  metapb.ZBufState_ZBuf_All,
	}
	resp, err := c.getClient().GetZBufs(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper update zbuf failed: %s", err.Error()))
		return
	}
	defer func() {
		atomic.StoreInt64(&c.lastZBufCheck, tsc.UnixNano())
	}()

	if resp.GetZbuf() == nil {
		return
	}

	shouldRm := make([]string, 0, 128)
	c.zBufs.Range(func(key, value interface{}) bool {

		found := false
		for _, zBuf := range resp.Zbuf {
			if zBuf.Id == key.(string) {
				found = true
				break
			}
		}
		if !found {
			shouldRm = append(shouldRm, key.(string))
		}

		return true
	})

	for _, id := range shouldRm {
		c.zBufs.Delete(id)
	}

	for _, zbuf := range resp.GetZbuf() {
		c.zBufs.Store(zbuf.Id, zbuf)
	}
}

func (c *fclient) updateGroups(ctx context.Context) {

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := &keeperpb.GetGroupsRequest{
		Header: c.requestHeader(),
		State:  metapb.GroupState_Group_All,
	}

	resp, err := c.getClient().GetGroups(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper get all groups failed: %s", err.Error()))
		return
	}
	defer func() {
		atomic.StoreInt64(&c.lastGroupCheck, tsc.UnixNano())
	}()

	if resp.GetGroup() == nil {
		return
	}

	shouldRm := make([]uint32, 0, 128)
	c.groups.Range(func(key, value interface{}) bool {

		found := false
		for _, g := range resp.Group {
			if g.Id == key.(uint32) {
				found = true
				break
			}
		}
		if !found {
			shouldRm = append(shouldRm, key.(uint32))
		}

		return true
	})

	for _, id := range shouldRm {
		c.groups.Delete(id)
	}

	newWritableGroups := make([]uint32, 0, 128)
	for _, group := range resp.GetGroup() {
		c.groups.Store(group.GetId(), group)
		if group.State == metapb.GroupState_Group_ReadWrite {
			newWritableGroups = append(newWritableGroups, group.Id)
		}
	}
	c.writableGroups.Store(newWritableGroups)
}

// locationUpdateLoop does the location(zbuf, group service) updating in background.
func (c *fclient) locationUpdateLoop() {
	defer c.wg.Done()

	ctx1, cancel := context.WithCancel(c.ctx)
	defer cancel()

	ticker1 := time.NewTicker(c.cfg.ZBufsInterval)
	defer ticker1.Stop()

	ticker2 := time.NewTicker(c.cfg.GroupsInterval)
	defer ticker2.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker1.C:
			c.updateZBufs(ctx1)
		case <-ticker2.C:
			c.updateGroups(ctx1)
		}
	}
}

// BatchDeleteCnt is count of oids waiting for being sent to Keeper.
const BatchDeleteCnt = 1024

func (c *fclient) delLoop() {
	defer c.wg.Done()

	ctx1, cancel := context.WithCancel(c.ctx)
	defer cancel()

	oids := make([]uint64, 0, BatchDeleteCnt)

	for {
		if len(oids) == BatchDeleteCnt {
			ctx, cancel2 := context.WithTimeout(ctx1, c.timeout)
			req := &keeperpb.DeleteObjsRequest{
				Header: c.requestHeader(),
				Oids:   oids,
			}
			_, err := c.getClient(false).DeleteObjs(ctx, req)
			cancel2()

			oids = oids[:0]

			if err != nil {
				time.Sleep(time.Second)
				continue
			}
		}
		oid, has := c.delRing.TryPop()
		if !has {
			time.Sleep(time.Second)
			continue
		}
		oids = append(oids, oid)
	}
}

func (c *fclient) Close() {
	c.cancel()
	c.wg.Wait()

	c.conns.Range(func(_, cc interface{}) bool {
		if err := cc.(*grpc.ClientConn).Close(); err != nil {
			xlog.Errorf("[keeper] failed to close gRPC clientConn: %s", err.Error())
		}
		return true
	})
}

// GetClusterID returns the ClusterID.
func (c *baseClient) GetClusterID() uint64 {
	return c.clusterID
}

// GetLeaderAddr returns the leader address.
func (c *baseClient) GetLeaderAddr() string {
	leaderAddr := c.leader.Load()
	if leaderAddr == nil {
		return ""
	}
	return leaderAddr.(string)
}

func (c *fclient) AllocateDiskID(ctx context.Context) (uint32, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := c.requestHeader()
	resp, err := c.getClient(false).AllocateDiskID(ctx, req)
	cancel()

	if err != nil {
		return 0, err
	}

	return resp.GetDiskId(), nil
}

func (c *fclient) GetZBuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error) {

	if !forceUpdate {
		v, ok := c.zBufs.Load(instanceID)
		if ok {
			return v.(*metapb.ZBuf), nil
		}
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := &keeperpb.ZbufRequest{
		Header:     c.requestHeader(),
		InstanceId: instanceID,
	}
	resp, err := c.getClient(false).GetZBuf(ctx, req)
	cancel()

	if err != nil {
		return nil, err
	}

	if resp.GetZbuf() == nil {
		err := xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("instance_id: %d", instanceID))
		xlog.Warn(err.Error())
		return nil, err
	}

	c.zBufs.Store(instanceID, resp.GetZbuf())

	return resp.Zbuf, nil
}

// GetWritableGroup gets a writable group by the object size(it will decide which disk type we will use).
//
// For fclient, the load balance algorithm behind this method is:
//
// 1. Principle:
// 1.1 If each client is balanced, the cluster is balanced.
// 1.2 Care I/O more in client side, disk picker in keeper server cares capacity more.
//
// 2. For each client:
// 2.1 there is a group fatigue value in client whole lifecycle.
// 2.2 using two random choices to pick two candidates, then chose the one which has a smaller fatigue value.
//
// 3. Optimization of I/O:
// 3.1 Sometimes return a writable group with NVMe devices when the object_size belongs to SATA according to the policy.
//     We should utilize the ability of I/O in NVMe fully.
//
// If the logic described above cannot work well in our model, please modify the codes and change the comment.
func (c *fclient) GetWritableGroup(ctx context.Context, objectSize uint64, exclusive []uint32) (candidate *metapb.Group, err error) {

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	ppp := (*config.PutPolicies)(atomic.LoadPointer(&c.putPolicies))
	pp := *ppp
	a := pp.GetGroupAttr(objectSize)

	return c.tryGetWritableGroup(ctx, a)
}

func (c *fclient) tryGetWritableGroup(ctx context.Context, attr uint64) ([]*metapb.Group, error) {

	v, ok := c.writableGroups.Load(attr)
	if !ok {
		// TODO
	}
	return pick2Group(v.(*metapb.Groups)), nil
}

func pick2Group(groups *metapb.Groups) []*metapb.Group {

	gs := groups.GetGroups()
	n := len(gs)

	ret := make([]*metapb.Group, 2)
	i0, i1 := xrand.PickTwo(int64(n))
	ret[0], ret[1] = gs[i0], gs[i1]

	return ret
}

func (c *fclient) GetGroup(ctx context.Context, groupID uint32, forceUpdate bool) (*metapb.Group, error) {

	if !forceUpdate {
		v, ok := c.groups.Load(groupID)
		if ok {
			return v.(*metapb.Group), nil
		}
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := &keeperpb.GetGroupRequest{
		Header: c.requestHeader(),
		Id:     groupID,
	}
	resp, err := c.getClient(false).GetGroup(ctx, req)
	cancel()

	if err != nil {
		return nil, err
	}

	if resp.GetGroup() == nil {
		err := xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("group_id: %d", groupID))
		xlog.Warn(err.Error())
		return nil, err
	}

	c.groups.Store(groupID, resp.GetGroup())

	return resp.GetGroup(), nil
}

func (c *fclient) DeleteObj(ctx context.Context, oid uint64) error {

	c.delRing.Push(oid)
	return nil
}

// leaderClient gets the fclient of current keeper leader.
func (c *fclient) leaderClient() keeperpb.KEEPERClient {
	if cc, ok := c.conns.Load(c.GetLeaderAddr()); ok {
		return keeperpb.NewKEEPERClient(cc.(*grpc.ClientConn))
	}
	return nil
}

// followerClient gets the fclient of current keeper follower.
func (c *fclient) followerClient() (keeperpb.KEEPERClient, string) {

}

// getClient gets a keeperpb.KEEPERClient.
func (c *fclient) getClient() keeperpb.KEEPERClient {

	addrs := c.GetMembers()
	var cc *grpc.ClientConn
	var err error
	if len(addrs) < 1 {
		return nil
	}

	for i := 0; i < len(addrs); i++ {
		addr := addrs[xrand.Uint32n(uint32(len(addrs)))]
		if cc, err = c.getOrCreateGRPCConn(addr); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(c.ctx, c.timeout)
		resp, err2 := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		if err2 == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			healthCancel()
			return keeperpb.NewKEEPERClient(cc)
		}
		healthCancel()
	}
	return nil
}

func (c *fclient) requestHeader() *keeperpb.RequestHeader {
	return &keeperpb.RequestHeader{
		BoxId:     c.boxID,
		ClusterId: c.clusterID,
		SenderId:  c.instanceID,
	}
}

const pageSize = 4 * 1024

// calcFatigue calculates fatigue value by object size,
// the logic is copied from zaipkg/xio/sched.
// Fatigue & object_size should not just be linear relation.
func calcFatigue(n uint64) float64 {
	n = n / pageSize
	return 200 + (math.Pow(float64(n), 0.6) * 0.25)
}
