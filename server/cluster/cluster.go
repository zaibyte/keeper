package cluster

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"

	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// These codes are propose statemachine result value.
const (
	StmApplied  = 0
	StmRejected = 1 // STM rejects committed request because the version is not matched.
)

var (
	StmNotImplemented = uint64(orpc.ErrNotImplemented) // No such operation supported in state machine.
)

type Cluster interface {
	Start() error
	Stop()

	// GetVersion gets version of STM inside Cluster.
	// Used for comparing STM version when the requests maybe conflict with other requests.
	// We could regard the version is a optimistic lock.
	// It seems that the lock impacts too much, but I think it's okay, because the conflict is rare for Keeper:
	// 1. All keeper server won't keep cache of STM which means all data are read through raft read process.
	//	The only chance of inconsistency happens is between the gap of reading and using.
	// 2. Most of modifications are made by heartbeat. Each heartbeat will only be invoked by one role (extent, zbuf ...),
	//	there is no chance that different keeper handles the same role's heartbeat at the same time when the interval of
	//	each heartbeat is long enough. What's more, some status could not be changed back (e.g. broken disk could not be set
	// 	to be healthy no matter what happened), no harmful changing will be made by heartbeat.
	// 3. TODO checking all methods' behavior in STM.
	GetVersion(ctx context.Context) (uint64, error)

	CMember

	ZBufer
	Extenter

	Jober
}

// CMember provides methods to access cluster members.
type CMember interface {
	// GetClusterID gets cluster id.
	GetClusterID() uint64
	// GetLeaderID returns the leader node ID of the specified Raft cluster based
	// on local node's knowledge. The returned boolean value indicates whether the
	// leader information is available.
	GetLeaderID() (uint64, bool, error)
	// GetNodeID gets raft NodeID.
	GetNodeID() uint64

	// GetKeepers gets Keeper's node_id(in cluster) & address(keeper grpc address, not raft cluster).
	// The header in *keeperpb.GetMemberResponse is nil (fill it by invoker).
	GetKeepers(ctx context.Context) (*keeperpb.GetMemberResponse, error)
	// AddKeeper adds Keeper node, it'll be invoked at keeper server starting.
	AddKeeper(ctx context.Context, nodeID uint64, addr string) error

	// AddNode adds cluster node. After succeed, we could start the node's service.
	// It's used for adding new node into raft cluster.
	AddNode(ctx context.Context, nodeID uint64, addr string) error
	// RemoveNode removes node from cluster.
	// After remove, the keeper which belongs to will be removed too.
	RemoveNode(ctx context.Context, nodeID uint64) error
}

// ZBufer provides methods to access ZBuf (include Disks which belong to a certain ZBuf) info in Cluster.
type ZBufer interface {
	// GetAllZBufs gets all *metapb.ZBuf in this box.
	// Any return could be ignored if error is not nil.
	GetAllZBufs(ctx context.Context) ([]*metapb.ZBuf, error)
	// GetZBuf gets *metapb.ZBuf by its instance_id.
	// Any return could be ignored if error is not nil.
	GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error)
	// PutZBuf adds/updates *metapb.ZBuf.
	// Return the newest states after putting.
	//
	// Get new states after being applied to state machine.
	// State machine will check the consistence between heartbeat & origin one,
	// so the final states should be got by getting from state machine again.
	PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error)
	OfflineZBuf(ctx context.Context, id string, params *stmpb.OfflineParams) error
	// RemoveZBuf removes ZBuf instance (Only in tombstone state could be removed).
	RemoveZBuf(ctx context.Context, id string) error

	Disker
}

// Disker provides methods to control disks.
type Disker interface {
	OfflineDisk(ctx context.Context, diskID string, params *stmpb.OfflineParams) error
	RemoveDisk(ctx context.Context, diskID string) error
}

// Extenter provides methods to access Extent (include Group which is a set of Extent) info in Cluster.
type Extenter interface {
	// PutExtParams puts extent creating params.
	// Each version will only have one set of params, and cannot be changed in the whole lifecycle in the same box.
	// Return non-nil error when:
	// 1. Reject propose.
	// 2. Params existed but not as same as old one.
	PutExtParams(ctx context.Context, version uint32, params *stmpb.ExtParams) error

	// GetExtent gets extents from Cluster, params' priority:
	// 1. extID, if non-zero, searching extent by extID.
	// 2. diskID, if non-zero, searching extents on this disk.
	// 3. instanceID, if non-zero, searching extents on this zbuf instance.
	// 4. If extID, diskID, instanceID are all zero, return all extents.
	GetExtent(ctx context.Context, instanceID, diskID string, extID uint32) ([]*metapb.Extent, error)
	// PutExtents puts new extents/new extents state into Cluster.
	// exts could be in different groups.
	// If it's new extents, version must be non-zero and the extente_id must be its group_id
	// (the final extent_id will be chosen inside the STM).
	PutExtents(ctx context.Context, exts *metapb.Extents, version uint64) error

	Grouper
}

// Grouper provides methods to access Group info in Cluster.
type Grouper interface {
	// GetAllGroups gets all *metapb.Group in this box.
	// Any return could be ignored if error is not nil.
	GetAllGroups(ctx context.Context) ([]*metapb.Group, error)
	// GetGroup gets *metapb.Group by its group_id.
	// Any return could be ignored if error is not nil.
	GetGroup(ctx context.Context, id uint32) (*metapb.Group, error)
	// GetWritableGroups get writable group_attr:groups.
	// Any return could be ignored if error is not nil.
	// If cnt is nil, return all writable groups.
	// Return group_attr:groups.
	GetWritableGroups(ctx context.Context, cnt map[uint64]uint32) (map[uint64]*metapb.Groups, error)

	// ListCollapse lists collapse groups.
	ListCollapse(ctx context.Context) ([]uint32, error)
	// RemoveCollapse removes collapse group by its id after manual fixing.
	RemoveCollapse(ctx context.Context, id uint32) error
}

type Jober interface {
	// ListOffline lists offline jobs.
	ListOffline(ctx context.Context) ([]*metapb.OfflineJob, error)
	// TODO I think offline job is enough for tracing.
}
