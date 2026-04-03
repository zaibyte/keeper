package meta

import (
	"context"
	"time"

	"github.com/zaibyte/zproto/pkg/stmpb"

	"github.com/zaibyte/zproto/pkg/keeperpb"

	"github.com/zaibyte/zproto/pkg/metapb"
)

// These codes are propose state-machine result value.
// Start from 1, 0 is reserved.
const (
	StmApplied = 1
	// StmRejected was returned when STM rejects committed request because the version is not matched or
	// there was unexpected error happened.
	// It's behavior inside the STM, won't break the rules controlled by consensus algorithm.
	StmRejected = 2
)

// Client is a interface for a meta client for Keeper Cluster.
//
// Some methods of Client (if access keeper elements which means non-cluster) will return version of STM.
// This version is used for comparing STM version when the requests maybe conflict with other requests.
// We could regard the version is a optimistic lock.
// The updating & conflict in keeper state-machine is rare & the concurrency could be controlled well.
// So we don't need MVCC:
//
//  1. All keeper server won't keep cache of STM which means all data are read through raft read process.
//     The only chance of inconsistency happens is between the gap of reading and using. In this case, we
//     may use dirty data to update STM.
//  2. Most of modifications are made by heartbeat. Each heartbeat will only be invoked by one role (extent, zbuf ...),
//     there is no chance that different keeper handles the same role's heartbeat at the same time when the interval of
//     each heartbeat is long enough. What's more, some status could not be changed back (e.g. broken disk could not be set
//     to be healthy no matter what happened), no harmful changing will be made by heartbeat. That means, we
//     don't need to check the version when handle heartbeat.
//  3. Only PutExtents needs to check version, avoiding new changes making extents have wrong states.
type Client interface {
	Member

	ZBufer
	Grouper

	Lifecycler

	Start() error
	Stop()
}

// Member provides methods to access keeper cluster members.
type Member interface {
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

// ZBufer provides methods to access ZBuf (include Disks which belong to a certain ZBuf) info in Client.
type ZBufer interface {
	// GetZBufs gets []*metapb.ZBuf in this box.
	// Any return could be ignored if error is not nil.
	// Using metapb.ZBufState_ZBuf_All for getting all zBufs.
	GetZBufs(ctx context.Context, state metapb.ZBufState) (zBufs []*metapb.ZBuf, version uint64, err error)
	// GetZBuf gets *metapb.ZBuf by its instance_id.
	// Any return could be ignored if error is not nil.
	GetZBuf(ctx context.Context, id string) (*metapb.ZBuf, error)
	// PutZBuf adds/updates *metapb.ZBuf.
	// If there is no instance_id in state-machine, the zBuf will be added into stm.
	// If already existed, the infos of zBuf will be updated.
	// Return the newest states after being applied to stm. Invoker may need the newest states.
	PutZBuf(ctx context.Context, zBuf *metapb.ZBuf) (*keeperpb.ZBufStateResponse, error)

	// PutZBufParams puts zBuf params, including:
	// replicas & extents creating params.
	// Cannot be changed in the whole lifecycle in the same box.
	//
	// Each version will only have one set of params.
	//
	// Return the params in stm.
	//
	// This method will be invoked only when:
	// Keeper server invokes this at starting with its config,
	PutZBufParams(ctx context.Context, params *stmpb.ZBufParams) (*stmpb.ZBufParams, error)
}

// GroupAttrWritableStat is the writable group infos of a certain group_attr.
type GroupAttrWritableStat struct {
	Cnt   uint64 // Writable groups count.
	Avail uint64 // Total avail size of writable groups.
}

type PrepareAddGroupsRet struct {
	ZBufs   []*metapb.ZBuf
	Stats   map[uint64]GroupAttrWritableStat
	Version uint64
}

// Grouper provides methods to access Group info in Client.
type Grouper interface {
	// GetGroups gets []*metapb.Group in this box.
	// Any return could be ignored if error is not nil.
	// Using metapb.GroupState_Group_All for getting all groups.
	GetGroups(ctx context.Context, state metapb.GroupState) ([]*metapb.Group, error)
	// GetGroup gets *metapb.Group by its group_id.
	// Any return could be ignored if error is not nil.
	GetGroup(ctx context.Context, id uint32) (*metapb.Group, error)

	// PrepareAddGroups prepare necessary elements for indicating/making new groups.
	PrepareAddGroups(ctx context.Context) (PrepareAddGroupsRet, error)
	// AddGroups adds new groups.
	// group_id will be assigned inside stm, any group_id in params will be ignored.
	// ext_id must be assigned its seq_id in caller side.
	AddGroups(ctx context.Context, groups []*metapb.Group, version uint64) error

	// UpdateExtents updates existed extents by heartbeat.
	// Return extents after updating in stm.
	//
	// It's designed for extent heartbeat only.
	// Each invoking is for one zBuf server extent heartbeat request.
	UpdateExtents(ctx context.Context, exts []*metapb.Extent) (afterUpdate *metapb.Extents, err error)
}

type OfflinePrepareRet struct {
	Job        *metapb.OfflineJob           // If there is an existed job for the scope..
	ZBufs      []*metapb.ZBuf               // zBufs in up state.
	DeviceExts map[string]*stmpb.DiskExtent // Extents belong to the offline job.
	Groups     map[uint32]*metapb.Group     // Extents' groups, for searching avail seq_id for new extents.
	Version    uint64
}

// Lifecycler provides methods to control/watch the lifecycle of Keeper elements.
type Lifecycler interface {
	// ListUnhealthy lists devices not healthy, includes:
	// 1. disconnected zBuf
	// 2. broken disk (but not already been created as a offline job)
	ListUnhealthy(ctx context.Context) ([]*metapb.UnhealthyDevice, error)

	// ListOfflineJob lists offline jobs.
	ListOfflineJob(ctx context.Context) ([]*metapb.OfflineJob, error)

	// ListCollapse lists collapse groups.
	ListCollapse(ctx context.Context) ([]uint32, error)
	// RemoveCollapse removes collapse group by its id after manual fixing, and these things must be done in the process:
	//
	// The major purpose of RemoveCollapse is to recycle group_id,
	// in most cases, we don't need to care about it too much,
	// which means there is no need to return details of the execution.
	// More discussion see: https://github.com/zaibyte/keeper/issues/130
	RemoveCollapse(ctx context.Context, id uint32) error

	// OfflinePrepare prepares offline job by getting necessary states & stm version.
	// If offline job is already existed, return the job & nil error.
	// The return extents are extents belong to zBuf/disk.
	OfflinePrepare(ctx context.Context, params *metapb.OfflinePrepareParams) (
		ret *OfflinePrepareRet, err error)
	// OfflineExec executes offline job.
	// job_id will be assigned inside stm.
	//
	// Actually it should have job as return value here if err is nil, but I just don't want. :P
	OfflineExec(ctx context.Context, params *metapb.OfflineExecParams) (err error)

	// Dump dumps state machine to binary for migrating to a new state machine.
	// We need it to speed up the whole migrating process when we got new implementation of Keeper with
	// new state machine structure.
	Dump(ctx context.Context) (d *stmpb.Dump, err error)

	// Clean cleans expired data by expiration.
	// Tombstone zBuf/disk & extents belong to them, done offline_job etc.
	// now is unix_nano_timestamp.
	Clean(ctx context.Context, expiration time.Duration, now int64) error
}
