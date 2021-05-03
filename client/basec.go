package keeper

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"g.tesamc.com/IT/zaipkg/grpcutil"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"github.com/pingcap/errors"

	"google.golang.org/grpc"
)

// baseC is a basic client for all other complex client.
// It provides basic connection maintainer & member updating.
type baseC struct {
	boxID      uint64
	clusterID  uint64
	instanceID uint64

	urls []string

	// Keeper leader URL
	leader atomic.Value // Store as string

	// address -> gRPC connection
	conns sync.Map // Store as map[string]*grpc.ClientConn

	checkLeaderCh chan struct{}

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	gRPCDialOptions  []grpc.DialOption
	timeout          time.Duration
	maxRetryTimes    int
	enableForwarding bool
}

var (
	// errFailInitClusterID is returned when failed to load clusterID from all supplied keeper addresses.
	errFailInitClusterID = errors.New("[keeper] failed to get cluster id")
	// errClosing is returned when request is canceled when client is closing.
	errClosing = errors.New("[keeper] closing")
)

// ClientOption configures client.
type ClientOption func(c *baseC)

// WithGRPCDialOptions configures the client with gRPC dial options.
func WithGRPCDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(c *baseC) {
		c.gRPCDialOptions = append(c.gRPCDialOptions, opts...)
	}
}

// WithCustomTimeoutOption configures the client with timeout option.
func WithCustomTimeoutOption(timeout time.Duration) ClientOption {
	return func(c *baseC) {
		c.timeout = timeout
	}
}

// WithForwardingOption configures the client with forwarding option.
func WithForwardingOption(enableForwarding bool) ClientOption {
	return func(c *baseC) {
		c.enableForwarding = enableForwarding
	}
}

// WithMaxErrorRetry configures the client max retry times when connect meets error.
func WithMaxErrorRetry(count int) ClientOption {
	return func(c *baseC) {
		c.maxRetryTimes = count
	}
}

// newBaseC returns a new baseC.
func newBaseC(ctx context.Context, urls []string, opts ...ClientOption) (*baseC, error) {
	ctx1, cancel := context.WithCancel(ctx)
	c := &baseC{
		urls:          urls,
		checkLeaderCh: make(chan struct{}, 1),
		ctx:           ctx1,
		cancel:        cancel,
		timeout:       defaultTimeout,
		maxRetryTimes: maxInitClusterRetries,
	}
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

func (c *baseC) initRetry(f func() error) error {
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

func (c *baseC) memberLoop() {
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
func (c *baseC) ScheduleCheckLeader() {
	select {
	case c.checkLeaderCh <- struct{}{}:
	default:
	}
}

// GetClusterID returns the ClusterID.
func (c *baseC) GetClusterID(context.Context) uint64 {
	return c.clusterID
}

// GetLeaderAddr returns the leader address.
func (c *baseC) GetLeaderAddr() string {
	leaderAddr := c.leader.Load()
	if leaderAddr == nil {
		return ""
	}
	return leaderAddr.(string)
}

// GetURLs returns the URLs.
// For testing use. It should only be called when the client is closed.
func (c *baseC) GetURLs() []string {
	return c.urls
}

func (c *baseC) initClusterID() error {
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

func (c *baseC) updateMember() error {
	for _, u := range c.urls {
		ctx, cancel := context.WithTimeout(c.ctx, updateMemberTimeout)
		members, err := c.getMembers(ctx, u)
		cancel()

		if err == nil {
			if !members.HasLeader {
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
		if err := c.switchLeader(members.GetMembers()[members.GetLeader()]); err != nil {
			return err
		}

	}
	return errors.New("leader address don't exist")
}

func (c *baseC) getMembers(ctx context.Context, url string) (*keeperpb.GetMemberResponse, error) {
	cc, err := c.getOrCreateGRPCConn(url)
	if err != nil {
		return nil, err
	}
	members, err := keeperpb.NewKEEPERClient(cc).GetMembers(ctx, &keeperpb.RequestHeader{BoxId: c.boxID, SenderId: c.instanceID})
	if err != nil {
		return nil, fmt.Errorf("error:%s target:%s status:%s", err, cc.Target(), cc.GetState().String())
	}
	return members, nil
}

func (c *baseC) updateURLs(members map[uint64]string) {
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

func (c *baseC) switchLeader(addr string) error {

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

func (c *baseC) getOrCreateGRPCConn(addr string) (*grpc.ClientConn, error) {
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
	if old, ok := c.conns.Load(addr); ok {
		cc.Close()
		xlog.Debugf("use old connection, target: %s, state; %s", cc.Target(), cc.GetState().String())
		return old.(*grpc.ClientConn), nil
	}
	c.conns.Store(addr, cc)
	return cc, nil
}
