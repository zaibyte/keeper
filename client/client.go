package client

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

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
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const (
	defaultTimeout        = 3 * time.Second
	dialTimeout           = 3 * time.Second
	updateMemberTimeout   = time.Second // Use a shorter timeout to recover faster from network isolation.
	maxInitClusterRetries = 100
)

// LeaderHealthCheckInterval might be changed in the unit to shorten the testing time.
var LeaderHealthCheckInterval = time.Second

// Client is a keeper client interface.
// It should not be used after calling Close().
//
// Client should have its own inside cache and maintain the consistence.
// If invoker finds the result is out of date, set forceUpdate = true for
// refreshing cache and getting new date from remote.
// Client cannot do the refresh without outside order when meet not found,
// because Client has no idea we really need it or not, there will be stupid
// that wasting I/O to get a date which is removed.
type Client interface {

	// Close closes the Client.
	Close()

	// GetClusterID gets the cluster ID.
	// Return cluster_id in client directly.
	GetClusterID() uint64
	// GetLeaderAddr returns current leader's address. It returns "" before
	// syncing leader from Keeper.
	GetLeaderAddr() string

	// GetZbuf gets zbuf info by its ID.
	// Using forceUpdate when instance not found, but invoker really need it because it appears in extent location.
	GetZbuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error)
	// GetWritableGroup gets a writable group which matches the objectSize by internal picking up logic.
	// Returns a set of Group for invoker picking up the best one by itself.
	// Because invoker may know the load of Group better than keeper (keeper has no I/O interface).
	// e.g. Invoker will use two-random choice algorithm which needs two candidates.
	// If There is no available writable group, return not found error. Invoker should give up putting and return orpc.ErrBoxFull.
	GetWritableGroup(ctx context.Context, objectSize uint64) ([]*metapb.Group, error)
	// GetGroup gets a group by id.
	// Using forceUpdate when group not found, but invoker really need it because it appears in oid.
	GetGroup(ctx context.Context, groupID uint32, forceUpdate bool) (*metapb.Group, error)

	// DeleteObj deletes object by oid.
	DeleteObj(ctx context.Context, oid uint64) error

	// AllocateDiskID allocates disk_id from Keeper.
	AllocateDiskID(ctx context.Context) (uint32, error)

	DumpSTM(ctx context.Context) (d *stmpb.Dump, err error)
}

// client implements Client based on baseClient.
type client struct {
	*baseClient

	cfg Config

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	leaderNetworkFailure int32

	// delRing is deletion ring buffer for reducing the loading of remote Keeper server.
	delRing *randring.U64Ring

	zbufs           sync.Map // instance_id: *metapb.ZBuf
	defaultDiskAttr uint64
	writableGroups  sync.Map // group_attr: *metapb.Groups

	groups sync.Map // group_id: *metapb.Group

	// PutPolicies maybe changed after
	putPolicies unsafe.Pointer // *config.PutPolicies
}

const (
	// DefaultWritableGroupsInterval is the interval of each request to Keeper to get
	// the newest writable groups with the highest scores.
	// In practice, we will add [0, 9) seconds on it,
	// the really interval will be [128, 137) seconds for getting more chances to use different
	// sets of group for each client.
	DefaultWritableGroupsInterval = 128 * time.Second
	// DefaultMaxWritableGroupsCnt is the default count of writable groups return by Keeper server.
	// 16 * 256GB (extent size) = 4TB at most, but if the loading of extent is balanced,
	// and all extent getting full. The avail space won't be much.
	// Using a coefficient = 4, try to get more groups and there will be more chance that
	// different client chooses different group (after picking up two randomly).
	// Enough for DefaultWritableGroupsInterval.
	DefaultMaxWritableGroupsCnt = 16 * 4

	DefaultZbufInterval      = 128 * time.Second
	DefaultGroupInterval     = 64 * time.Second
	DefaultPutPolicyInterval = time.Hour // PutPolicy won't be changed frequently.
)

type Config struct {
	BoxID      uint64
	InstanceID uint32

	MaxWritableGroupsCnt uint32

	WritableGroupsInterval time.Duration
	ZbufInterval           time.Duration
	GroupsInterval         time.Duration
	PutPolicyInterval      time.Duration
}

// New creates a Keeper client.
func New(cfg Config, keeperAddrs []string, opts ...ClientOption) (Client, error) {
	return NewWithContext(cfg, context.Background(), keeperAddrs, opts...)
}

// NewWithContext creates a Keeper client with context.
func NewWithContext(cfg Config, ctx context.Context, keeperAddrs []string, opts ...ClientOption) (Client, error) {
	xlog.Infof("[keeper] create keeper client with endpoints: %s", strings.Join(keeperAddrs, ","))

	xrand.Seed(tsc.UnixNano())

	base, err := newBaseClient(ctx, cfg.BoxID, cfg.InstanceID, keeperAddrs, opts...)
	if err != nil {
		return nil, err
	}
	c := &client{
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
	go c.leaderCheckLoop()
	go c.delLoop()

	return c, nil
}

func (c *client) adjustConfig() {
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
func (c *client) locationUpdateLoop() {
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

func (c *client) updateWritableGroups(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	ppp := (*config.PutPolicies)(atomic.LoadPointer(&c.putPolicies))
	pp := *ppp

	cnt := make(map[uint64]uint32, len(pp))

	for _, p := range pp {
		cnt[config.MakeGroupAttr(p.Version, p.PreferDiskCode)] = c.cfg.MaxWritableGroupsCnt
	}

	req := &keeperpb.GetWritableGroupRequest{
		Header: c.requestHeader(),
		Cnt:    cnt,
	}
	resp, err := c.getClient(false).GetWritableGroups(ctx, req)
	if err != nil {
		xlog.Warn(fmt.Sprintf("keeper update zbuf failed: %s", err.Error()))
		return
	}

	if resp.GetGroups() == nil {
		// Delete when no resp, because Keeper cannot find any writable groups.
		c.writableGroups.Range(func(key, value interface{}) bool {
			c.writableGroups.Delete(key)
			return true
		})
		return
	}

	for a, g := range resp.Groups {
		c.writableGroups.Store(a, g)
	}

	atomic.StoreUint64(&c.defaultDiskAttr, resp.GetDefaultAttr())
}

func (c *client) updateZBuf(ctx context.Context) {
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

func (c *client) updateGroups() {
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

func (c *client) updatePutPolicy() {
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

func (c *client) leaderCheckLoop() {
	defer c.wg.Done()

	leaderCheckLoopCtx, leaderCheckLoopCancel := context.WithCancel(c.ctx)
	defer leaderCheckLoopCancel()

	ticker := time.NewTicker(LeaderHealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.checkLeaderHealth(leaderCheckLoopCtx)
		}
	}
}

// BatchDeleteCnt is count of oids waiting for being sent to Keeper.
const BatchDeleteCnt = 1024

func (c *client) delLoop() {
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
				c.ScheduleCheckLeader()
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

func (c *client) checkLeaderHealth(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if cc, ok := c.conns.Load(c.GetLeaderAddr()); ok {
		healthCli := healthpb.NewHealthClient(cc.(*grpc.ClientConn))
		resp, err := healthCli.Check(ctx, &healthpb.HealthCheckRequest{Service: ""})
		rpcErr, ok := status.FromError(err)

		if (ok && isNetworkError(rpcErr.Code())) || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			atomic.StoreInt32(&(c.leaderNetworkFailure), int32(1))
		} else {
			atomic.StoreInt32(&(c.leaderNetworkFailure), int32(0))
		}
	}
}

func isNetworkError(code codes.Code) bool {
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}

func (c *client) Close() {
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

func (c *client) AllocateDiskID(ctx context.Context) (uint32, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := c.requestHeader()
	resp, err := c.getClient(false).AllocateDiskID(ctx, req)
	cancel()

	if err != nil {
		return 0, err
	}

	return resp.GetDiskId(), nil
}

func (c *client) GetZbuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error) {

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

func (c *client) GetWritableGroup(ctx context.Context, objectSize uint64) ([]*metapb.Group, error) {

	ppp := (*config.PutPolicies)(atomic.LoadPointer(&c.putPolicies))
	pp := *ppp
	a := pp.GetGroupAttr(objectSize)

	return c.tryGetWritableGroup(a)
}

func (c *client) tryGetWritableGroup(attr uint64) ([]*metapb.Group, error) {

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

func (c *client) GetGroup(ctx context.Context, groupID uint32, forceUpdate bool) (*metapb.Group, error) {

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

func (c *client) DeleteObj(ctx context.Context, oid uint64) error {

	c.delRing.Push(oid)
	return nil
}

// leaderClient gets the client of current PD leader.
func (c *client) leaderClient() keeperpb.KEEPERClient {
	if cc, ok := c.conns.Load(c.GetLeaderAddr()); ok {
		return keeperpb.NewKEEPERClient(cc.(*grpc.ClientConn))
	}
	return nil
}

// followerClient gets the client of current PD follower.
func (c *client) followerClient() (keeperpb.KEEPERClient, string) {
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
func (c *client) getClient(leaderFirst bool) keeperpb.KEEPERClient {

	if !leaderFirst { // If leader isn't first class, pick up follower first.
		followerClient, addr := c.followerClient()
		if followerClient != nil {
			xlog.Debugf("use follower client: %s", addr)
			return followerClient
		}

		// No follower return leader.
		return c.leaderClient()
	}

	// If leaderFirst but no leader available.
	if atomic.LoadInt32(&c.leaderNetworkFailure) == 1 {
		followerClient, addr := c.followerClient()
		if followerClient != nil {
			xlog.Debugf("use follower client: %s", addr)
			return followerClient
		}
	}
	return c.leaderClient()
}

func (c *client) requestHeader() *keeperpb.RequestHeader {
	return &keeperpb.RequestHeader{
		BoxId:     c.boxID,
		ClusterId: c.clusterID,
		SenderId:  uint64(c.instanceID),
	}
}
