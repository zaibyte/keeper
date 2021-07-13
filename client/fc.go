package client

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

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

// FClient is the fast version of fclient.
// It's built for supporting zai.Client.
//
// FClient should have its own inside cache and maintain the consistence.
// If invoker finds the result is out of date, set forceUpdate = true for
// refreshing cache and getting new date from remote.
// FClient cannot do the refresh without outside order when meet not found,
// because Client has no idea we really need it or not, there will be stupid
// that wasting I/O to get a date which is removed. It will only have basic
// refreshing & rechecking mechanism for getting the newest data.
//
// DO Not add features which zai.Client doesn't need.
// Performance tuning is welcome.
type FClient interface {
	// Close closes the Client.
	// Releases the resources.
	Close()

	// GetBoxID gets the keeper cluster's box_id.
	GetBoxID() uint64

	// GetZBuf gets a zBuf info by its ID.
	// Using forceUpdate when instance not found, but invoker really need it because it appears in extent location.
	// When forceUpdate == false, it should read from cache for speeding up.
	GetZBuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error)

	// GetWritableGroup gets a writable group which matches the objectSize by internal picking up logic.
	// Returns a group for invoker writing data to.
	//
	// If There is no available writable group, return not found error. Invoker should give up putting and return orpc.ErrBoxFull.
	GetWritableGroup(ctx context.Context, objectSize uint64) (candidate *metapb.Group, err error)
	// GetGroup gets a group by id.
	// Using forceUpdate when group not found, but invoker really need it because it appears in oid.
	GetGroup(ctx context.Context, groupID uint32, forceUpdate bool) (*metapb.Group, error)

	// DeleteObj deletes one object by oid.
	DeleteObj(ctx context.Context, oid uint64) error
}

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

	zbufs           sync.Map // instance_id: *metapb.ZBuf
	defaultDiskAttr uint64
	writableGroups  sync.Map // group_attr: *metapb.Groups

	groups sync.Map // group_id: *metapb.Group

	// PutPolicies maybe changed after
	putPolicies unsafe.Pointer // *config.PutPolicies

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

const (
	// DefaultWritableGroupsInterval is the interval of each request to Keeper to get
	// the newest writable groups with the highest scores.
	// In practice, we will add [0, 9) seconds on it,
	// the really interval will be [128, 137) seconds for getting more chances to use different
	// sets of group for each fclient.
	DefaultWritableGroupsInterval = 128 * time.Second
	// DefaultMaxWritableGroupsCnt is the default count of writable groups return by Keeper server.
	// 16 * 256GB (extent size) = 4TB at most, but if the loading of extent is balanced,
	// and all extent getting full. The avail space won't be much.
	// Using a coefficient = 4, try to get more groups and there will be more chance that
	// different fclient chooses different group (after picking up two randomly).
	// Enough for DefaultWritableGroupsInterval.
	DefaultMaxWritableGroupsCnt = 16 * 4

	DefaultZbufInterval      = 128 * time.Second
	DefaultGroupInterval     = 64 * time.Second
	DefaultPutPolicyInterval = time.Hour // PutPolicy won't be changed frequently.
)

type Config struct {
	BoxID      uint64
	InstanceID string

	MaxWritableGroupsCnt uint32

	WritableGroupsInterval time.Duration
	ZbufInterval           time.Duration
	GroupsInterval         time.Duration
	PutPolicyInterval      time.Duration
}

// NewFC creates a Keeper FClient.
func NewFC(cfg Config, keeperAddrs []string, opts ...ClientOption) (FClient, error) {
	return NewFCWithContext(cfg, context.Background(), keeperAddrs, opts...)
}

// NewFCWithContext creates a Keeper fclient with context.
func NewFCWithContext(cfg Config, ctx context.Context, keeperAddrs []string, opts ...ClientOption) (FClient, error) {
	xlog.Infof("[keeper] create keeper fclient with endpoints: %s", strings.Join(keeperAddrs, ","))

	xrand.Seed(tsc.UnixNano())

	base, err := newBaseClient(ctx, cfg.BoxID, cfg.InstanceID, keeperAddrs, opts...)
	if err != nil {
		return nil, err
	}
	c := &fclient{
		cfg:        cfg,
		baseClient: base,
		delRing:    randring.New(18), // 2^18 * 8B = 2MB.
	}

	c.adjustConfig()

	// Init at starting.
	c.updatePutPolicy()
	c.updateGroups()
	c.updateZBuf(ctx)
	c.updateWritableGroups(ctx)

	c.wg.Add(3)
	go c.locationUpdateLoop()
	go c.delLoop()

	return c, nil
}

func (c *fclient) adjustConfig() {
	if c.cfg.MaxWritableGroupsCnt == 0 {
		c.cfg.MaxWritableGroupsCnt = DefaultMaxWritableGroupsCnt
	}
	if c.cfg.WritableGroupsInterval == 0 {
		c.cfg.WritableGroupsInterval = DefaultWritableGroupsInterval + time.Duration(xrand.Int63n(9))*time.Second
	}
	if c.cfg.ZbufInterval == 0 {
		c.cfg.ZbufInterval = DefaultZbufInterval
	}
	if c.cfg.GroupsInterval == 0 {
		c.cfg.GroupsInterval = DefaultGroupInterval
	}
	if c.cfg.PutPolicyInterval == 0 {
		c.cfg.PutPolicyInterval = DefaultPutPolicyInterval
	}
}

// locationUpdateLoop does the location(zbuf, group service) updating in background.
func (c *fclient) locationUpdateLoop() {
	defer c.wg.Done()

	ctx1, cancel := context.WithCancel(c.ctx)
	defer cancel()

	ticker1 := time.NewTicker(c.cfg.WritableGroupsInterval)
	defer ticker1.Stop()

	ticker2 := time.NewTicker(c.cfg.ZbufInterval)
	defer ticker2.Stop()

	ticker3 := time.NewTicker(c.cfg.GroupsInterval)
	defer ticker3.Stop()

	ticker4 := time.NewTicker(c.cfg.PutPolicyInterval)
	defer ticker4.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker1.C:
			c.updateWritableGroups(ctx1)
		case <-ticker2.C:
			c.updateZBuf(ctx1)
		case <-ticker3.C:
			c.updateGroups()
		case <-ticker4.C:
			c.updatePutPolicy()
		}
	}
}

func (c *fclient) updateWritableGroups(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	ppp := (*config.PutPolicies)(atomic.LoadPointer(&c.putPolicies))
	pp := *ppp

	cnt := make(map[uint64]uint32, len(pp))

	for _, p := range pp {
		cnt[config.MakeGroupAttr(p.Version, p.PreferDiskCode)] = c.cfg.MaxWritableGroupsCnt
	}

	req := &keeperpb.GetGroupsRequest{
		Header: c.requestHeader(),
		State:  metapb.GroupState_Group_ReadWrite,
	}
	resp, err := c.getClient(false).GetGroups(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper update zbuf failed: %s", err.Error()))
		return
	}

	if resp.GetGroup() == nil {
		// Delete when no resp, because Keeper cannot find any writable groups.
		c.writableGroups.Range(func(key, value interface{}) bool {
			c.writableGroups.Delete(key)
			return true
		})
		return
	}

	for a, g := range resp.Group {
		c.writableGroups.Store(a, g)
	}

	atomic.StoreUint64(&c.defaultDiskAttr, resp.GetDefaultAttr())
}

func (c *fclient) updateZBuf(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := c.requestHeader()
	resp, err := c.getClient(false).GetAllZBufs(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper update zbuf failed: %s", err.Error()))
		return
	}

	if resp.GetZbufs() == nil {
		return
	}

	for _, zbuf := range resp.GetZbufs() {
		// We ignore offline zbuf here, because zbuf won't be many, it's okay to maintain
		// the whole history.
		c.zbufs.Store(zbuf.Id, zbuf)
	}
}

func (c *fclient) updateGroups() {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	req := c.requestHeader()
	resp, err := c.getClient(false).GetAllGroups(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper get all groups failed: %s", err.Error()))
		return
	}

	if resp.GetGroups() == nil {
		return
	}

	for _, group := range resp.GetGroups() {
		// We ignore removed group here, because the life of a group should be forever.
		c.groups.Store(group.GetId(), group)
	}
}

func (c *fclient) updatePutPolicy() {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	req := c.requestHeader()
	resp, err := c.getClient(false).GetPutPolicy(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper get all groups failed: %s", err.Error()))
		return
	}

	if resp.GetPolicies() == nil {
		return
	}

	pp := resp.GetPolicies()
	putPolicies := make([]config.PutPolicy, len(pp))

	for i, p := range pp {
		putPolicies[i] = config.PutPolicy{
			Min:        p.GetMin(),
			Max:        p.GetMax(),
			Version:    p.GetVersion(),
			PreferDisk: p.GetPreferDisk().String(),
		}
	}

	atomic.StorePointer(&c.putPolicies, unsafe.Pointer(&putPolicies))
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

func (c *fclient) GetZbuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error) {

	if !forceUpdate {
		v, ok := c.zbufs.Load(instanceID)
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

	c.zbufs.Store(instanceID, resp.GetZbuf())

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
func (c *fclient) GetWritableGroup(ctx context.Context, objectSize uint64) ([]*metapb.Group, error) {

	ppp := (*config.PutPolicies)(atomic.LoadPointer(&c.putPolicies))
	pp := *ppp
	a := pp.GetGroupAttr(objectSize)

	return c.tryGetWritableGroup(a)
}

func (c *fclient) tryGetWritableGroup(attr uint64) ([]*metapb.Group, error) {

	v, ok := c.writableGroups.Load(attr)
	if !ok {
		v, ok = c.writableGroups.Load(atomic.LoadUint64(&c.defaultDiskAttr))
		if !ok {
			return nil, xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("no writable group for attr: %s", config.GroupAttrToStr(attr)))
		}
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

// leaderClient gets the fclient of current PD leader.
func (c *fclient) leaderClient() keeperpb.KEEPERClient {
	if cc, ok := c.conns.Load(c.GetLeaderAddr()); ok {
		return keeperpb.NewKEEPERClient(cc.(*grpc.ClientConn))
	}
	return nil
}

// followerClient gets the fclient of current PD follower.
func (c *fclient) followerClient() (keeperpb.KEEPERClient, string) {
	addrs := c.GetFollowerAddr()
	var cc *grpc.ClientConn
	var err error
	if len(addrs) < 1 {
		return nil, ""
	}

	for i := 0; i < len(addrs); i++ {
		addr := addrs[xrand.Int63n(int64(len(addrs)))]
		if cc, err = c.getOrCreateGRPCConn(addr); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(c.ctx, c.timeout)
		resp, err2 := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		if err2 == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			healthCancel()
			return keeperpb.NewKEEPERClient(cc), addr
		}
		healthCancel()
	}
	return nil, ""
}

// getClient gets a keeperpb.KEEPERClient.
// if leaderFirst == true, try to pick up leader connections first,
// it could save a bit forwarding cost(follower to leader, when follower wants to create a proposal).
func (c *fclient) getClient(leaderFirst bool) keeperpb.KEEPERClient {

	if !leaderFirst { // If leader isn't first class, pick up follower first.
		followerClient, addr := c.followerClient()
		if followerClient != nil {
			xlog.Debugf("use follower fclient: %s", addr)
			return followerClient
		}

		// No follower return leader.
		return c.leaderClient()
	}

	// If leaderFirst but no leader available.
	if atomic.LoadInt32(&c.leaderNetworkFailure) == 1 {
		followerClient, addr := c.followerClient()
		if followerClient != nil {
			xlog.Debugf("use follower fclient: %s", addr)
			return followerClient
		}
	}
	return c.leaderClient()
}

func (c *fclient) requestHeader() *keeperpb.RequestHeader {
	return &keeperpb.RequestHeader{
		BoxId:     c.boxID,
		ClusterId: c.clusterID,
		SenderId:  uint64(c.instanceID),
	}
}
