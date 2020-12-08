package keeper

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"
)

// Client is a keeper client.
// It should not be used after calling Close().
type Client interface {
	// Get gets the box ID from keeper.
	GetBoxID(ctx context.Context) uint64
	// Get gets the cluster ID from keeper.
	GetClusterID(ctx context.Context) uint64
	// GetAllMembers gets the members Info from Keeper.
	GetAllMembers(ctx context.Context) ([]*keeperpb.Member, error)
	// GetLeaderAddr returns current leader's address. It returns "" before
	// syncing leader from server.
	GetLeaderAddr() string

	// GetIncrID gets a auto-increment ID from PD.
	GetIncrID(ctx context.Context) (uint64, error)

	// GetGroupByID gets a group by id.
	GetGroupByID(ctx context.Context, regionID uint64) (*Group, error)
	// GetWritableGroup gets a writable group which matches the objectSize.
	GetWritableGroup(ctx context.Context, objectSize int) (*Group, error)

	// GetInstanceAddr gets instance address by its ID.
	GetInstanceAddr(ctx context.Context, instanceID uint64) (string, error)

	// Close closes the client.
	Close()
}
