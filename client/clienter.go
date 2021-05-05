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
//
// Clienter should have its own inside cache and maintain the consistence.
// If invoker finds the result is out of date, set forceUpdate = true for
// refreshing cache and getting new date from remote.
// Clienter cannot do the refresh without outside order when meet not found,
// because Clienter has no idea we really need it or not, there will be stupid
// that wasting I/O to get a date which is removed.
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
	// Using forceUpdate when instance not found, but invoker really need it because it appears in extent location.
	GetZbuf(ctx context.Context, instanceID uint32, forceUpdate bool) (*metapb.ZBuf, error)
	// GetWritableGroup gets a writable group which matches the objectSize by internal picking up logic.
	// Returns a set of Group for invoker picking up the best one by itself.
	// Because invoker may know the load of Group better than keeper (keeper has no I/O interface).
	// e.g. Invoker will use two-random choice algorithm which needs two candidates.
	// If There is no available writable group, return not found error. Invoker should give up putting and return orpc.ErrBoxFull.
	GetWritableGroup(ctx context.Context, objectSize int) ([]*keeperpb.Group, error)
	// GetGroupByID gets a group by id.
	// Using forceUpdate when group not found, but invoker really need it becasue it appears in oid.
	GetGroupByID(ctx context.Context, groupID uint32, forceUpdate bool) (*keeperpb.Group, error)

	// DeleteObj deletes object by oid.
	DeleteObj(ctx context.Context, oid uint64) error
}
