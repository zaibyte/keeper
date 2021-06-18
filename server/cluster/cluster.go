package cluster

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/stmpb"

	"g.tesamc.com/IT/zproto/pkg/keeperpb"

	"g.tesamc.com/IT/zaipkg/orpc"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

// These codes are propose state-machine result value.
const (
	StmApplied = 0
	// StmRejected was returned when STM rejects committed request because the version is not matched.
	// It's behavior inside the STM, won't break the rules controlled by consensus algorithm.
	StmRejected = 1
)

var (
	StmNotImplemented = uint64(orpc.ErrNotImplemented) // No such operation supported in state machine.
)

type Cluster interface {
	Start() error
	Stop()

	CMember

	// GetVersion gets version of STM inside Cluster.
	// Used for comparing STM version when the requests maybe conflict with other requests.
	// We could regard the version is a optimistic lock.
	//
	// In present, there is no methods relies on it, keeping it just in case.
	//
	// It seems that this global lock impacts too much, but I think it's okay, because the conflict is rare for Keeper:
	// 1. All keeper server won't keep cache of STM which means all data are read through raft read process.
	//	The only chance of inconsistency happens is between the gap of reading and using.
	// 2. Most of modifications are made by heartbeat. Each heartbeat will only be invoked by one role (extent, zbuf ...),
	//	there is no chance that different keeper handles the same role's heartbeat at the same time when the interval of
	//	each heartbeat is long enough. What's more, some status could not be changed back (e.g. broken disk could not be set
	// 	to be healthy no matter what happened), no harmful changing will be made by heartbeat.
	GetVersion(ctx context.Context) (uint64, error)

	ZBufer
	Extenter

	Jober

	// Dump dumps state machine to binary for migrating to a new state machine.
	// We need it to speed up the whole migrating process when we got new implementation of Keeper with
	// new state machine structure.
	Dump(ctx context.Context) (d *stmpb.Dump, err error)
}

// CMember provides methods to access raft & keeper cluster members.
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
	// GetZBufs gets []*metapb.ZBuf in this box.
	// Any return could be ignored if error is not nil.
	// Using metapb.ZBufState_ZBuf_All for getting all zBufs.
	GetZBufs(ctx context.Context, state metapb.ZBufState) ([]*metapb.ZBuf, error)
	// GetZBuf gets *metapb.ZBuf by its instance_id.
	// Any return could be ignored if error is not nil.
	GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error)
	// PutZBuf adds/updates *metapb.ZBuf.
	// If there is no instance_id in state-machine, the zBuf will be added into stm.
	// If already existed, the infos of zBuf will be updated.
	// Return the newest states after being applied to stm. Invoker may need the newest states.
	PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error)
	// OfflineZBuf sets zBuf instance offline.
	// Return *metapb.OfflineJob if succeed.
	// If offline job is already existed, return the job too.
	OfflineZBuf(ctx context.Context, id string, params *stmpb.OfflineParams) (off *metapb.OfflineJob, err error)
	// RemoveZBuf removes ZBuf instance.
	// Only in tombstone state could be removed, if not return an error.
	RemoveZBuf(ctx context.Context, id string) error

	Disker // Disk is element of zBuf.
}

// Disker provides methods to control disks.
// Disk must be added/updated by zBuf heartbeat, so there won't be such methods.
// Although diskID is global unique, we need pass instanceID for searching the disk faster.
type Disker interface {
	// OfflineDisk sets disk offlien.
	// Return *metapb.OfflineJob if succeed.
	// If offline job is already existed, return the job too.
	OfflineDisk(ctx context.Context, instanceID, diskID string, params *stmpb.OfflineParams) (off *metapb.OfflineJob, err error)
	// RemoveDisk removes disk.
	// Only in tombstone state could be removed, if not return an error.
	RemoveDisk(ctx context.Context, instanceID, diskID string) error
}

// Extenter provides methods to access Extent (include Group which is a replica-set of extents) info in Cluster.
type Extenter interface {
	// PutExtParams puts extent creating params.
	// Each version will only have one set of params, and cannot be changed in the whole lifecycle in the same box.
	// Return non-nil error when:
	// 1. Reject propose by raft framework.
	// 2. Params existed but not as same as old one.
	//
	// This method will be invoked only when:
	// Keeper server invokes this at starting with its config,
	// if the config is empty, the default params in extutil.DefaultExtParams will be used.
	PutExtParams(ctx context.Context, version uint32, params *stmpb.ExtParams) error

	// GetExtent gets extents from Cluster, params' priority:
	// 1. extID, if non-zero, searching extent by extID.
	// 2. diskID, if non-zero, searching extents on this disk.
	// 3. instanceID, if non-zero, searching extents on this zbuf instance.
	// 4. If extID, diskID, instanceID are all zero, return all extents.
	GetExtent(ctx context.Context, instanceID, diskID string, extID uint32) ([]*metapb.Extent, error)
	// PutExtents puts/updates new/old extents.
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
	// RemoveCollapse removes collapse group by its id after manual fixing, and these things would be done:
	// 1. check extent clone job
	// 2. updating clone job's parent if has
	// 3. free group & its group_id
	// More discussion see: https://g.tesamc.com/IT/keeper/issues/130
	RemoveCollapse(ctx context.Context, id uint32) error
}

type Jober interface {
	// ListOffline lists offline jobs.
	ListOffline(ctx context.Context) ([]*metapb.OfflineJob, error)
	// TODO I think offline job is enough for tracing.
}
