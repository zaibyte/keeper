package server

import (
	"context"
	"time"

	"github.com/zaibyte/zaipkg/config/settings"
	"github.com/zaibyte/zproto/pkg/metapb"

	"github.com/templexxx/tsc"
)

const (
	defaultZBufConnectedCheckInterval = settings.DefaultZBufHeartbeatInterval / 3 * 2
)

// checkZBufConnected checks zBuf is disconnected or not by last heartbeat timestamp.
func (s *Server) checkZBufConnected() {

	s.metaLock.Lock()
	defer s.metaLock.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	zBufs, _, err := s.metaC.GetZBufs(ctx, metapb.ZBufState_ZBuf_Up)
	if err != nil {
		return
	}

	threshold := int64(4 * settings.DefaultZBufHeartbeatInterval)
	now := tsc.UnixNano()

	for _, zBuf := range zBufs {
		if zBuf.LastHeartbeat+threshold < now {
			zBuf.State = metapb.ZBufState_ZBuf_Disconnected

			ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
			_, _ = s.metaC.PutZBuf(ctx2, zBuf) // We don't care the result
			cancel2()
		}
	}
}
