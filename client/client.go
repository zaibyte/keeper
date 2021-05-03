package client

import (
	"context"
	"sync"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"
)

// Client implements Clienter based on baseClient.
type Client struct {
	*baseClient

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	leaderNetworkFailure int32
}

// New creates a PD client.
func New(pdAddrs []string, opts ...ClientOption) (Clienter, error) {
	return NewClientWithContext(context.Background(), pdAddrs, opts...)
}

// NewClientWithContext creates a PD client with context.
func NewClientWithContext(ctx context.Context, pdAddrs []string, opts ...ClientOption) (Clienter, error) {
	log.Info("[pd] create pd client with endpoints", zap.Strings("pd-address", pdAddrs))
	base, err := newBaseClient(ctx, addrsToUrls(pdAddrs), security, opts...)
	if err != nil {
		return nil, err
	}
	c := &client{
		baseClient:        base,
		checkTSDeadlineCh: make(chan struct{}),
	}

	c.updateTSODispatcher()
	c.wg.Add(3)
	go c.tsLoop()
	go c.tsCancelLoop()
	go c.leaderCheckLoop()

	return c, nil
}

func (G *Client) Start() error {
	panic("implement me")
}

func (G *Client) Close() {
	panic("implement me")
}

func (G *Client) GetClusterID() uint64 {
	panic("implement me")
}

func (G *Client) GetLeaderAddr() string {
	panic("implement me")
}

func (G *Client) GetZBufAddrs(ctx context.Context, instanceID uint64) ([]string, error) {
	panic("implement me")
}

func (G *Client) GetWritableGroup(ctx context.Context, objectSize int) (*keeperpb.Group, error) {
	panic("implement me")
}

func (G *Client) GetGroupByID(ctx context.Context, regionID uint64) (*keeperpb.Group, error) {
	panic("implement me")
}

func (G *Client) DeleteObj(ctx context.Context, oid uint64) error {
	panic("implement me")
}
