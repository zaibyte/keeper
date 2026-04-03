package client

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zaibyte/keeper/pkg/config"
	xconfig "github.com/zaibyte/zaipkg/config"
	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zaipkg/orpc"
	"github.com/zaibyte/zaipkg/randring"
	"github.com/zaibyte/zaipkg/typeutil"
	"github.com/zaibyte/zaipkg/xerrors"
	"github.com/zaibyte/zaipkg/xlog"
	"github.com/zaibyte/zaipkg/xmath/xrand"
	"github.com/zaibyte/zproto/pkg/keeperpb"
	"github.com/zaibyte/zproto/pkg/metapb"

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

	cfg FCConfig

	replicas int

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
	// TODO only ext_v1 in present, using sync.Map for supporting more versions.
	nvmeRatio          int64        // ratio [0, 100], writable capacity ratio of NVMe devices in this box.
	fatigues           sync.Map     // group_id:fatigues (float64)
	nvmeWritableGroups atomic.Value // []uint32, group_id collection.
	sataWritableGroups atomic.Value
	groups             sync.Map // group_id: *metapb.Group

	// PutPolicies maybe changed after keeper servers started.
	// TODO put policy is raw in present, support it after it's getting well enough.
	// putPolicies unsafe.Pointer // *config.PutPolicies

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

func (c *fclient) GetClusterID() uint64 {
	return c.clusterID
}

const (
	DefaultUpdateZBufInterval = 7 * time.Second // < Half of settings.DefaultZBufHeartbeatInterval
	// DefaultUpdateGroupsInterval is the interval of each request to Keeper to get the newest groups.
	DefaultUpdateGroupsInterval = 28 * time.Second // < Half of defaultGroupCheckingInterval.
)

// FCConfig is the config of fclient.
type FCConfig struct {
	ClusterID           uint64            `toml:"cluster_id"`
	InstanceID          string            `toml:"instance_id"`
	KeeperAddrs         []string          `toml:"keeper_addrs"`
	ZBufsCheckInterval  typeutil.Duration `toml:"zbufs_check_interval"`
	GroupsCheckInterval typeutil.Duration `toml:"groups_check_interval"`
}

// NewFC creates a Keeper FClient.
func NewFC(cfg FCConfig, opts ...Option) (FClient, error) {
	return NewFCWithContext(cfg, context.Background(), cfg.KeeperAddrs, opts...)
}

var _fc FClient = new(fclient)

// NewFCWithContext creates a Keeper fclient with context.
func NewFCWithContext(cfg FCConfig, ctx context.Context, keeperAddrs []string, opts ...Option) (*fclient, error) {
	xlog.Infof("[keeper] create keeper fclient with endpoints: %s", strings.Join(keeperAddrs, ","))

	xrand.Seed(tsc.UnixNano())

	if cfg.InstanceID == "" {
		cfg.InstanceID = "n/a"
	}

	base, err := newBaseClient(ctx, cfg.ClusterID, cfg.InstanceID, keeperAddrs, opts...)
	if err != nil {
		return nil, err
	}
	c := &fclient{
		cfg:        cfg,
		baseClient: base,
		delRing:    randring.New(18), // 2^18 * 8B = 2MB. Enough for holding deletion.
	}

	c.adjustConfig()

	pa, err := c.GetClient().GetZBufParams(ctx, c.requestHeader())
	if err != nil {
		c.Close()
		return nil, err
	}

	c.replicas = int(pa.Params.Replicas)

	// Init at starting.
	c.updateZBufs(ctx)
	c.updateGroups(ctx)

	c.wg.Add(2)
	go c.locationUpdateLoop()
	go c.delLoop()

	return c, nil
}

func (c *fclient) adjustConfig() {

	xconfig.Adjust(&c.cfg.ZBufsCheckInterval, DefaultUpdateZBufInterval)
	xconfig.Adjust(&c.cfg.GroupsCheckInterval, DefaultUpdateGroupsInterval)
}

func (c *fclient) updateZBufs(ctx context.Context) {

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req := &keeperpb.GetZBufsRequest{
		Header: c.requestHeader(),
		State:  metapb.ZBufState_ZBuf_All,
	}
	resp, err := c.GetClient().GetZBufs(ctx, req)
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
		if !found { // Not found in new data, should be removed.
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

	resp, err := c.GetClient().GetGroups(ctx, req)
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

	nvmegs := make([]uint32, 0, 128)
	satags := make([]uint32, 0, 128)
	totalWritableCap, nvmeWritableCap := uint64(0), uint64(0)
	for _, group := range resp.GetGroup() {
		c.groups.Store(group.GetId(), group)
		if group.State == metapb.GroupState_Group_ReadWrite {

			ready := true
			for _, ext := range group.Exts {
				if ext.Created == 0 {
					ready = false
				}
			}
			if ready {
				totalWritableCap += group.Avail
				if group.PreferDisk == metapb.DiskType_Disk_NVMe {
					nvmeWritableCap += group.Avail
					nvmegs = append(nvmegs, group.Id)
				} else {
					satags = append(satags, group.Id)
				}
			}
		}
	}
	c.nvmeWritableGroups.Store(nvmegs)
	c.sataWritableGroups.Store(satags)

	atomic.StoreInt64(&c.nvmeRatio, int64((float64(nvmeWritableCap)/float64(totalWritableCap))*100))
}

// locationUpdateLoop does the location(zbuf, group service) updating in background.
func (c *fclient) locationUpdateLoop() {
	defer c.wg.Done()

	ctx1, cancel := context.WithCancel(c.ctx)
	defer cancel()

	ticker1 := time.NewTicker(c.cfg.ZBufsCheckInterval.Duration)
	defer ticker1.Stop()

	ticker2 := time.NewTicker(c.cfg.GroupsCheckInterval.Duration)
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
			_, err := c.GetClient().DeleteObjs(ctx, req)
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

func (c *fclient) GetZBuf(ctx context.Context, instanceID string) (*metapb.ZBuf, error) {

	v, ok := c.zBufs.Load(instanceID)
	if ok {
		return v.(*metapb.ZBuf), nil
	}

	// We assume that there is no way to pass a non-existed instanceID.
	// If not found, means the cache is too old, try to request Keeper.

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := &keeperpb.GetZBufRequest{
		Header: c.requestHeader(),
		Id:     instanceID,
	}
	resp, err := c.GetClient().GetZBuf(ctx, req)
	cancel()

	if err != nil {
		return nil, err
	}

	if resp.GetZbuf() == nil {
		err = xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("instance_id: %s", instanceID))
		xlog.Warn(err.Error())
		return nil, err
	}

	c.zBufs.Store(instanceID, resp.GetZbuf())

	return resp.Zbuf[0], nil
}

const mustNVMeSize = 128 * 1024

var (
	ext1nvmeAttr = config.MakeGroupAttr(uint32(settings.ExtV1), uint32(metapb.DiskType_Disk_NVMe))
	extsataAttr  = config.MakeGroupAttr(uint32(settings.ExtV1), uint32(metapb.DiskType_Disk_SATA))
	attrs        = [2]uint64{ext1nvmeAttr, extsataAttr}
)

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
//
//	We should utilize the ability of I/O in NVMe fully.
//
// If the logic described above cannot work well in our model, please modify the codes and change the comment.
func (c *fclient) GetWritableGroup(ctx context.Context, objectSize int, exclusive []uint32) (*metapb.Group, error) {

	if len(exclusive) != 0 { // Means last GetWritableGroup may return unhealthy group, try to update groups.
		go c.updateGroups(context.Background())
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var attr uint64
	// TODO only support ext_v1:nvme & ext_v1:sata in present
	if objectSize <= mustNVMeSize {
		attr = ext1nvmeAttr
	} else {
		if int64(xrand.Uint32n(100)) <= atomic.LoadInt64(&c.nvmeRatio) {
			attr = ext1nvmeAttr
		} else {
			attr = extsataAttr
		}
	}

	gps, err := c.pickTwoWritableGroups(ctx, attr, exclusive)
	if err != nil {
		return nil, err
	}

	f0, ok := c.fatigues.Load(gps[0])

	var f0v float64
	if ok {
		f0v = f0.(float64)
	}

	f1, ok := c.fatigues.Load(gps[1])

	var f1v float64
	if ok {
		f1v = f1.(float64)
	}

	if f0v < f1v {
		f0v += calcFatigue(objectSize)
		c.fatigues.Store(gps[0], f0v)
		g, _ := c.groups.Load(gps[0])
		return g.(*metapb.Group), nil
	}
	f1v += calcFatigue(objectSize)
	c.fatigues.Store(gps[1], f1v)
	g, _ := c.groups.Load(gps[1])
	return g.(*metapb.Group), nil
}

func (c *fclient) pickTwoWritableGroups(ctx context.Context, attr uint64, exclusive []uint32) ([]uint32, error) {

	candidates := c.getAllCandidates(attr, exclusive)

	nextAttr := uint64(0)
	if attr == attrs[0] {
		nextAttr = attrs[1]
	} else {
		nextAttr = attrs[0]
	}

	if len(candidates) == 0 {
		if atomic.LoadInt64(&c.lastGroupCheck)+int64(time.Second) < tsc.UnixNano() {

			candidates = c.getAllCandidates(nextAttr, exclusive)
			if len(candidates) == 0 {
				return nil, xerrors.WithMessage(orpc.ErrBoxFull, "could not find writable group the last check is in second")
			}
		} else {
			c.updateGroups(ctx)

			candidates = c.getAllCandidates(attr, exclusive)
			if len(candidates) == 0 {
				candidates = c.getAllCandidates(nextAttr, exclusive)
				if len(candidates) == 0 {
					return nil, xerrors.WithMessage(orpc.ErrBoxFull, "could not find writable group after checking")
				}
			}
		}
	}

	a, b := xrand.PickTwo(int64(len(candidates)))
	return []uint32{candidates[a], candidates[b]}, nil
}

func (c *fclient) getAllCandidates(attr uint64, exclusive []uint32) []uint32 {

	var gps []uint32
	if _, t := config.ParseGroupAttr(attr); t == uint32(metapb.DiskType_Disk_NVMe) {
		gps = c.nvmeWritableGroups.Load().([]uint32)
	} else {
		gps = c.sataWritableGroups.Load().([]uint32)
	}

	if len(exclusive) == 0 {
		return gps
	}

	candidates := make([]uint32, 0, len(gps))
	for _, id := range gps {
		in := false
		for _, ex := range exclusive {
			if id == ex {
				in = true
				break
			}
		}
		if !in {
			candidates = append(candidates, id)
		}
	}
	return candidates
}

func (c *fclient) GetGroup(ctx context.Context, groupID uint32) (*metapb.Group, error) {

	v, ok := c.groups.Load(groupID)
	if ok {
		return v.(*metapb.Group), nil
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	req := &keeperpb.GetGroupRequest{
		Header: c.requestHeader(),
		Id:     groupID,
	}
	resp, err := c.GetClient().GetGroup(ctx, req)
	cancel()

	if err != nil {
		return nil, err
	}

	if resp.GetGroup() == nil {
		err = xerrors.WithMessage(orpc.ErrNotFound, fmt.Sprintf("group_id: %d", groupID))
		xlog.Warn(err.Error())
		return nil, err
	}

	c.groups.Store(groupID, resp.GetGroup())

	return resp.GetGroup()[0], nil
}

func (c *fclient) DeleteObj(oid uint64) error {

	c.delRing.Push(oid)
	return nil
}

func (c *fclient) GetReplicas() int {
	return c.replicas
}

// GetClient gets a keeperpb.KEEPERClient.
func (c *fclient) GetClient() keeperpb.KEEPERClient {

	addrs := c.GetMembers()
	var cc *grpc.ClientConn
	var err error
	if len(addrs) < 1 {
		return &NopClient{}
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
	return &NopClient{}
}

func (c *fclient) requestHeader() *keeperpb.RequestHeader {
	return &keeperpb.RequestHeader{
		ClusterId: c.clusterID,
		SenderId:  c.instanceID,
	}
}

const pageSize = 4 * 1024

// calcFatigue calculates fatigue value by object size,
// the logic is copied from zaipkg/xio/sched.
// Fatigue & object_size should not just be linear relation.
func calcFatigue(n int) float64 {
	n = n / pageSize
	return 200 + (math.Pow(float64(n), 0.6) * 0.25)
}
