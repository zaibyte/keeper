package client

import (
	"context"
	"time"

	"g.tesamc.com/IT/zproto/pkg/metapb"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"
)

const (
	defaultTimeout        = 3 * time.Second
	dialTimeout           = 3 * time.Second
	updateMemberTimeout   = time.Second // Use a shorter timeout to recover faster from network isolation.
	maxInitClusterRetries = 100
	retryInterval         = 1 * time.Second
	maxRetryTimes         = 5
)

// LeaderHealthCheckInterval might be changed in the unit to shorten the testing time.
var LeaderHealthCheckInterval = time.Second

// Clienter is a keeper client interface.
// It should not be used after calling Close().
type Clienter interface {

	// Close closes the Clienter.
	Close()

	// GetClusterID gets the cluster ID.
	// Return cluster_id in client directly.
	GetClusterID() uint64
	// GetLeaderAddr returns current leader's address. It returns "" before
	// syncing leader from Keeper.
	GetLeaderAddr() string

	// GetZbuf gets zbuf info by its ID.
	GetZbuf(ctx context.Context, instanceID uint32) (*metapb.ZBuf, error)
	// GetWritableGroup gets a writable group which matches the objectSize by internal picking up logic.
	GetWritableGroup(ctx context.Context, objectSize int) (*keeperpb.Group, error)
	// GetGroupByID gets a group by id.
	GetGroupByID(ctx context.Context, groupID uint32) (*keeperpb.Group, error)
	// DeleteObj deletes object by oid.
	DeleteObj(ctx context.Context, oid uint64) error
}
