package client

import (
	"context"

	"github.com/zaibyte/zaipkg/orpc"
	"github.com/zaibyte/zaipkg/xerrors"

	"github.com/zaibyte/zproto/pkg/keeperpb"

	"google.golang.org/grpc"
)

// NopClient implements keeperpb.KEEPERClient.
// Using it when cannot get a healthy keeperpb.KEEPERClient.
type NopClient struct {
}

var _nop keeperpb.KEEPERClient = new(NopClient)

var ErrNoHealthyKeeperServer = xerrors.WithMessage(orpc.ErrNotBootstrapped, "no keeper server is healthy")

func (n *NopClient) GetMembers(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.GetMemberResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) AddNode(ctx context.Context, in *keeperpb.AddNodeRequest, opts ...grpc.CallOption) (*keeperpb.ResponseHeader, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) RemoveNode(ctx context.Context, in *keeperpb.RemoveNodeRequest, opts ...grpc.CallOption) (*keeperpb.ResponseHeader, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetZBufs(ctx context.Context, in *keeperpb.GetZBufsRequest, opts ...grpc.CallOption) (*keeperpb.GetZBufResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetZBuf(ctx context.Context, in *keeperpb.GetZBufRequest, opts ...grpc.CallOption) (*keeperpb.GetZBufResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) ZBufHeartbeat(ctx context.Context, in *keeperpb.ZBufHeartbeatRequest, opts ...grpc.CallOption) (*keeperpb.ZBufHeartbeatResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetGroups(ctx context.Context, in *keeperpb.GetGroupsRequest, opts ...grpc.CallOption) (*keeperpb.GetGroupResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetGroup(ctx context.Context, in *keeperpb.GetGroupRequest, opts ...grpc.CallOption) (*keeperpb.GetGroupResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) ExtentHeartbeat(ctx context.Context, in *keeperpb.ExtentHeartbeatRequest, opts ...grpc.CallOption) (*keeperpb.ExtentHeartbeatResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) ListUnhealthy(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.ListUnhealthyResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) ListOfflineJob(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.ListOfflineJobResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) ListCollapse(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.ListCollapseResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) RemoveCollapse(ctx context.Context, in *keeperpb.RemoveCollapseRequest, opts ...grpc.CallOption) (*keeperpb.ResponseHeader, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) Offline(ctx context.Context, in *keeperpb.OfflineRequest, opts ...grpc.CallOption) (*keeperpb.OfflineResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) Dump(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.DumpResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) Clean(ctx context.Context, in *keeperpb.CleanRequest, opts ...grpc.CallOption) (*keeperpb.ResponseHeader, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) DeleteObjs(ctx context.Context, in *keeperpb.DeleteObjsRequest, opts ...grpc.CallOption) (*keeperpb.ResponseHeader, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetPutPolicy(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.GetPutPolicyResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}

func (n *NopClient) GetZBufParams(ctx context.Context, in *keeperpb.RequestHeader, opts ...grpc.CallOption) (*keeperpb.GetZBufParamsResponse, error) {
	return nil, ErrNoHealthyKeeperServer
}
