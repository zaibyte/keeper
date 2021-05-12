package raft

import (
	"context"

	"g.tesamc.com/IT/zproto/pkg/stmpb"
)

// KVer executes the expressions.
// It provides a flexible way to access kv pairs in Cluster.
type KVer interface {
	Do(ctx context.Context, exps []stmpb.Expression) (ret interface{}, err error)
}
