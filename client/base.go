package client

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/zaipkg/grpcutil"
	"g.tesamc.com/IT/zaipkg/grpcutil/compression/lz4"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"

	"google.golang.org/grpc"
)

// baseClient is a basic client for all other complex client.
// It provides basic connection maintainer & member updating.
type baseClient struct {
	boxID      uint64
	clusterID  uint64
	instanceID string

	urls []string

	// Keeper leader URL
	leader    atomic.Value // Store as string
	followers atomic.Value // Store as []string

	// address -> gRPC connection
	conns sync.Map // Store as map[string]*grpc.ClientConn

	checkLeaderCh chan struct{} // TODO should be checkMember

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	gRPCDialOptions []grpc.DialOption
	gRPCCallOptions []grpc.CallOption
	timeout         time.Duration
	maxRetryTimes   int
}

var (
	// errFailInitClusterID is returned when failed to load clusterID from all supplied keeper addresses.
	errFailInitClusterID = errors.New("[keeper] failed to get cluster id")
)

// ClientOption configures client.
type ClientOption func(c *baseClient)

// WithGRPCDialOptions configures the client with gRPC dial options.
func WithGRPCDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(c *baseClient) {
		c.gRPCDialOptions = append(c.gRPCDialOptions, opts...)
	}
}

func WithGRPCCallOption(opts ...grpc.CallOption) ClientOption {
	return func(c *baseClient) {
		c.gRPCCallOptions = append(c.gRPCCallOptions, opts...)
	}
}

// WithCustomTimeoutOption configures the client with timeout option.
func WithCustomTimeoutOption(timeout time.Duration) ClientOption {
	return func(c *baseClient) {
		c.timeout = timeout
	}
}

// WithMaxErrorRetry configures the client max retry times when connect meets error.
func WithMaxErrorRetry(count int) ClientOption {
	return func(c *baseClient) {
		c.maxRetryTimes = count
	}
}

// newBaseClient returns a new baseClient.
func newBaseClient(ctx context.Context, boxID uint64, instanceID string, urls []string, opts ...ClientOption) (*baseClient, error) {

	ctx1, cancel := context.WithCancel(ctx)
	c := &baseClient{
		boxID:         boxID,
		instanceID:    instanceID,
		urls:          urls,
		checkLeaderCh: make(chan struct{}, 1),
		ctx:           ctx1,
		cancel:        cancel,
		timeout:       defaultTimeout,
		maxRetryTimes: maxInitClusterRetries,
	}

	WithGRPCCallOption(grpc.UseCompressor(lz4.Name))(c)

	for _, opt := range opts {
		opt(c)
	}

	if err := c.initRetry(c.initClusterID); err != nil {
		c.cancel()
		return nil, err
	}
	if err := c.initRetry(c.updateMember); err != nil {
		c.cancel()
		return nil, err
	}
	xlog.Infof("[keeper] init cluster id: %d in box: %d", c.clusterID, c.boxID)

	c.wg.Add(1)
	go c.memberLoop()

	return c, nil
}

func (c *baseClient) initRetry(f func() error) error {
	var err error
	for i := 0; i < c.maxRetryTimes; i++ {
		if err = f(); err == nil {
			return nil
		}
		select {
		case <-c.ctx.Done():
			return err
		case <-time.After(time.Second):
		}
	}
	return err
}

func (c *baseClient) memberLoop() {
	defer c.wg.Done()

	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()

	for {
		select {
		case <-c.checkLeaderCh:
		case <-time.After(time.Minute):
		case <-ctx.Done():
			return
		}

		if err := c.updateMember(); err != nil {
			xlog.Errorf("[keeper] failed updateMember: %s", err.Error())
		}
	}
}

// ScheduleCheckLeader is used to check leader.
func (c *baseClient) ScheduleCheckLeader() {
	select {
	case c.checkLeaderCh <- struct{}{}:
	default:
	}
}

// GetURLs returns the URLs.
// For testing use. It should only be called when the client is closed.
func (c *baseClient) GetURLs() []string {
	return c.urls
}

func (c *baseClient) initClusterID() error {
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	for _, u := range c.urls {
		timeoutCtx, timeoutCancel := context.WithTimeout(ctx, c.timeout)
		members, err := c.getMembers(timeoutCtx, u)
		timeoutCancel()
		if err != nil || members.GetHeader() == nil {
			xlog.Warnf("[keeper] failed to get cluster id, url: %s: %s", u, err.Error())
			continue
		}
		c.clusterID = members.GetHeader().GetClusterId()
		return nil
	}
	return errFailInitClusterID
}

func (c *baseClient) updateMember() error {
	for _, u := range c.urls {
		ctx, cancel := context.WithTimeout(c.ctx, updateMemberTimeout)
		members, err := c.getMembers(ctx, u)
		cancel()

		if err == nil {
			if !members.LeaderAvail {
				err = errors.New("leader address don't exist")
			}
		}

		// Failed to get keeper leader
		if err != nil {
			xlog.Infof("[keeper] cannot update member from this address: %s: %s",
				u, err.Error())
			select {
			case <-c.ctx.Done():
				return err
			default:
				continue
			}
		}

		c.updateURLs(members.GetMembers())
		c.updateFollowers(members.GetMembers(), members.GetLeader())

		if err := c.switchLeader(members.GetMembers()[members.GetLeader()]); err != nil {
			return err
		}

	}
	return errors.New("leader address don't exist")
}

func (c *baseClient) getMembers(ctx context.Context, url string) (*keeperpb.GetMemberResponse, error) {
	cc, err := c.getOrCreateGRPCConn(url)
	if err != nil {
		return nil, err
	}
	members, err := keeperpb.NewKEEPERClient(cc).GetMembers(ctx,
		&keeperpb.RequestHeader{BoxId: c.boxID, SenderId: c.instanceID}, c.gRPCCallOptions...)
	if err != nil {
		return nil, fmt.Errorf("error:%s target:%s status:%s", err, cc.Target(), cc.GetState().String())
	}
	return members, nil
}

func (c *baseClient) updateFollowers(members map[uint64]string, leader uint64) {
	var addrs []string
	for id, addr := range members {
		if id != leader {
			addrs = append(addrs, addr)
		}
	}
	c.followers.Store(addrs)
}

func (c *baseClient) updateURLs(members map[uint64]string) {
	urls := make([]string, 0, len(members))
	for _, url := range members {
		urls = append(urls, url)
	}

	sort.Strings(urls)
	// the url list is same.
	if reflect.DeepEqual(c.urls, urls) {
		return
	}

	xlog.Infof("[keeper] update member urls, old: %s, new: %s", strings.Join(c.urls, ", "), strings.Join(urls, ", "))
	c.urls = urls
}

func (c *baseClient) switchLeader(addr string) error {

	oldLeader := c.GetLeaderAddr()
	if addr == oldLeader {
		return nil
	}

	if _, err := c.getOrCreateGRPCConn(addr); err != nil {
		xlog.Warnf("[keeper] failed to connect leader, leader: %s: %s", addr, err.Error())
		return err
	}

	c.leader.Store(addr)
	xlog.Infof("[keeper] switch leader, new-leader: %s, old-leader: %s", addr, oldLeader)
	return nil
}

func (c *baseClient) getOrCreateGRPCConn(addr string) (*grpc.ClientConn, error) {
	conn, ok := c.conns.Load(addr)
	if ok {
		return conn.(*grpc.ClientConn), nil
	}

	dCtx, cancel := context.WithTimeout(c.ctx, dialTimeout)
	defer cancel()
	cc, err := grpcutil.GetClientConn(dCtx, addr, nil, c.gRPCDialOptions...)
	if err != nil {
		return nil, err
	}
	if old, ok := c.conns.Load(addr); ok { // In the creating process, other thread creates a connection.
		cc.Close()
		xlog.Debugf("use old connection, target: %s, state; %s", cc.Target(), cc.GetState().String())
		return old.(*grpc.ClientConn), nil
	}
	c.conns.Store(addr, cc)

	return cc, nil
}

// GetFollowerAddr returns the follower address.
func (c *baseClient) GetFollowerAddr() []string {
	followerAddrs := c.followers.Load()
	if followerAddrs == nil {
		return []string{}
	}
	return followerAddrs.([]string)
}
