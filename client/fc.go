package client

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// FClient is the fast version of client.
// It's built for supporting zai.Client.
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
