// Package hbext provides methods of heartbeat stream for extent.

package hbext

import (
	"context"
	"errors"
	"sync"
	"time"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/keeper/server/core"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
)

const (
	heartbeatStreamKeepAliveInterval = time.Minute
	heartbeatChanCapacity            = 1024
)

type HeartbeatStream interface {
	Send(response *keeperpb.ExtentHeartbeatResponse) error
}

type streamUpdate struct {
	zbufID uint32
	stream HeartbeatStream
}

// HeartbeatStreams is the bridge of communication with ZBuf instance.
type HeartbeatStreams struct {
	wg             sync.WaitGroup
	hbStreamCtx    context.Context
	hbStreamCancel context.CancelFunc
	clusterID      uint64
	streams        map[uint32]HeartbeatStream
	msgCh          chan *keeperpb.ExtentHeartbeatResponse
	streamCh       chan streamUpdate
	zbufer         cluster.ZBufer
	needRun        bool // For test only.
}

// NewHeartbeatStreams creates a new HeartbeatStreams which enable background running by default.
func NewHeartbeatStreams(ctx context.Context, clusterID uint64, zbufer cluster.ZBufer) *HeartbeatStreams {
	return newHbStreams(ctx, clusterID, zbufer, true)
}

// NewTestHeartbeatStreams creates a new HeartbeatStreams for test purpose only.
// Please use NewHeartbeatStreams for other usage.
func NewTestHeartbeatStreams(ctx context.Context, clusterID uint64, zbufer cluster.ZBufer, needRun bool) *HeartbeatStreams {
	return newHbStreams(ctx, clusterID, zbufer, needRun)
}

func newHbStreams(ctx context.Context, clusterID uint64, zbufer cluster.ZBufer, needRun bool) *HeartbeatStreams {
	hbStreamCtx, hbStreamCancel := context.WithCancel(ctx)
	hs := &HeartbeatStreams{
		hbStreamCtx:    hbStreamCtx,
		hbStreamCancel: hbStreamCancel,
		clusterID:      clusterID,
		streams:        make(map[uint32]HeartbeatStream),
		msgCh:          make(chan *keeperpb.ExtentHeartbeatResponse, heartbeatChanCapacity),
		streamCh:       make(chan streamUpdate, 1),
		zbufer:         zbufer,
		needRun:        needRun,
	}
	if needRun {
		hs.wg.Add(1)
		go hs.run()
	}
	return hs
}

func (s *HeartbeatStreams) run() {
	defer xlog.LogPanic()

	defer s.wg.Done()

	keepAliveTicker := time.NewTicker(heartbeatStreamKeepAliveInterval)
	defer keepAliveTicker.Stop()

	keepAlive := &keeperpb.ExtentHeartbeatResponse{Header: &keeperpb.ResponseHeader{ClusterId: s.clusterID}}

	for {
		select {
		case update := <-s.streamCh:
			s.streams[update.zbufID] = update.stream
		case msg := <-s.msgCh:
			zid := msg.GetId()
			zbf := s.zbufer.GetZBuf(zid)
			if zbf == nil {
				xlog.Errorf("failed to get zbuf, instance-id: %d, group-id: %d, group-seq: %d",
					zid, msg.GetId(), msg.GetSeqId())
				delete(s.streams, zid)
				continue
			}
			if stream, ok := s.streams[zid]; ok {
				if err := stream.Send(msg); err != nil {
					xlog.Errorf("failed to send heartbeat message, instance-id: %d, group-id: %d, group-seq: %d",
						zid, msg.GetId(), msg.GetSeqId())
					delete(s.streams, zid)
				}
			} else {
				xlog.Debugf("heartbeat stream not found, skip send message, instance-id: %d, group-id: %d, group-seq: %d",
					zid, msg.GetId(), msg.GetSeqId())
			}
		case <-keepAliveTicker.C:
			for zid, stream := range s.streams {
				zbf := s.zbufer.GetZBuf(zid)
				if zbf == nil {
					xlog.Errorf("failed to get zbuf, instance-id: %d", zid)
					delete(s.streams, zid)
					continue
				}
				if err := stream.Send(keepAlive); err != nil {
					xlog.Warnf("failed to send keepalive message, zbuf maybe disconnected, instance-id: %d: %s", zid, err.Error())
					delete(s.streams, zid)
				}
			}
		case <-s.hbStreamCtx.Done():
			return
		}
	}
}

// Close closes background running.
func (s *HeartbeatStreams) Close() {
	s.hbStreamCancel()
	s.wg.Wait()
}

// BindStream binds a stream with a specified zbuf.
func (s *HeartbeatStreams) BindStream(zid uint32, stream HeartbeatStream) {
	update := streamUpdate{
		zbufID: zid,
		stream: stream,
	}
	select {
	case s.streamCh <- update:
	case <-s.hbStreamCtx.Done():
	}
}

// SendMsg sends a message to related zbuf.
func (s *HeartbeatStreams) SendMsg(ext *core.ExtentInfo, jobState keeperpb.JobState, msg *keeperpb.ExtentHeartbeatResponse) {

	msg.Header = &keeperpb.ResponseHeader{ClusterId: s.clusterID}
	msg.Id = ext.GroupID
	msg.SeqId = uint32(ext.SeqID)
	msg.State = ext.State
	msg.JobState = jobState

	select {
	case s.msgCh <- msg:
	case <-s.hbStreamCtx.Done():
	}
}

// SendErr sends a error message to related zbuf.
func (s *HeartbeatStreams) SendErr(errType uint32, errMsg string) {
	msg := &keeperpb.ExtentHeartbeatResponse{
		Header: &keeperpb.ResponseHeader{
			ClusterId: s.clusterID,
			Error: &keeperpb.Error{
				Type:    errType,
				Message: errMsg,
			},
		},
	}

	select {
	case s.msgCh <- msg:
	case <-s.hbStreamCtx.Done():
	}
}

// MsgLength gets the length of msgCh.
// For test only.
func (s *HeartbeatStreams) MsgLength() int {
	return len(s.msgCh)
}

// Drain consumes message from msgCh when disable background running.
// For test only.
func (s *HeartbeatStreams) Drain(count int) error {
	if s.needRun {
		return errors.New("hbstream running enabled")
	}
	for i := 0; i < count; i++ {
		<-s.msgCh
	}
	return nil
}
