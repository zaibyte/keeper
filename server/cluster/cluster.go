package cluster

import (
	"g.tesamc.com/IT/keeper/server/core"
)

type Cluster interface {
	Start() error
	Stop()
	GetZBufByID(id uint32) *core.ZBufInfo
}
