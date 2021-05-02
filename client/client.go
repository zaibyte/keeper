package keeper

import (
	"context"
)

// Client is a keeper client.
// It should not be used after calling Close().
type Client interface {

	// GetClusterID gets the cluster ID from keeper.
	GetClusterID(ctx context.Context) uint64

	// GetLeaderAddr returns current leader's address. It returns "" before
	// syncing leader from server.
	GetLeaderAddr() string

	// GetGroupByID gets a group by id.
	GetGroupByID(ctx context.Context, regionID uint64) (*Group, error)
	// GetWritableGroup gets a writable group which matches the objectSize.
	GetWritableGroup(ctx context.Context, objectSize int) (*Group, error)

	// GetInstanceAddrs gets instance addresses by its ID.
	GetInstanceAddrs(ctx context.Context, instanceID uint64) ([]string, error)

	// Close closes the client.
	Close()
}
