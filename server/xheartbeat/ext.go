package xheartbeat

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"g.tesamc.com/IT/keeper/server/cluster"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zproto/pkg/keeperpb"
	"g.tesamc.com/IT/zproto/pkg/metapb"
)

const (
	heartbeatStreamKeepAliveInterval = time.Minute
	heartbeatChanCapacity            = 1024
)

type ExtentStream interface {
	Send(response *keeperpb.ExtentHeartbeatResponse) error
}

type extStreamUpdate struct {
	extentID uint32
	stream   ExtentStream
}

// ExtStream is the bridge of communication with ZBuf instance.
type ExtStream struct {
	wg             sync.WaitGroup
	hbStreamCtx    context.Context
	hbStreamCancel context.CancelFunc
	boxID          uint64
	clusterID      uint64
	streams        map[uint32]ExtentStream
	msgCh          chan *keeperpb.ExtentHeartbeatResponse
	streamCh       chan extStreamUpdate
	extInfoer      cluster.Extenter
	needRun        bool // For test only.
}

// NewExtStreams creates a new ExtStream which enable background running by default.
func NewExtStreams(ctx context.Context, boxID, clusterID uint64, extInfoer cluster.Extenter) *ExtStream {
	return newHbStreams(ctx, boxID, clusterID, extInfoer, true)
}

// NewTestExtStreams creates a new ExtStream for test purpose only.
// Please use NewExtStreams for other usage.
func NewTestExtStreams(ctx context.Context, boxID, clusterID uint64, extInfoer cluster.Extenter, needRun bool) *ExtStream {
	return newHbStreams(ctx, boxID, clusterID, extInfoer, needRun)
}

func newHbStreams(ctx context.Context, boxID, clusterID uint64, extInfoer cluster.Extenter, needRun bool) *ExtStream {
	hbStreamCtx, hbStreamCancel := context.WithCancel(ctx)
	hs := &ExtStream{
		hbStreamCtx:    hbStreamCtx,
		hbStreamCancel: hbStreamCancel,
		boxID:          boxID,
		clusterID:      clusterID,
		streams:        make(map[uint32]ExtentStream),
		msgCh:          make(chan *keeperpb.ExtentHeartbeatResponse, heartbeatChanCapacity),
		streamCh:       make(chan extStreamUpdate, 1),
		extInfoer:      extInfoer,
		needRun:        needRun,
	}
	if needRun {
		hs.wg.Add(1)
		go hs.run()
	}
	return hs
}

func (s *ExtStream) run() {
	defer xlog.LogPanic()

	defer s.wg.Done()

	keepAliveTicker := time.NewTicker(heartbeatStreamKeepAliveInterval)
	defer keepAliveTicker.Stop()

	keepAlive := &keeperpb.ExtentHeartbeatResponse{Header: &keeperpb.ResponseHeader{BoxId: s.boxID, ClusterId: s.clusterID}}

	for {
		select {
		case update := <-s.streamCh:
			s.streams[update.extentID] = update.stream
		case msg := <-s.msgCh:
			extID := msg.Extent.GetId()
			exts, _ := s.extInfoer.GetExtent(context.Background(), 0, 0, extID) // Ignore error here.
			if exts == nil {
				xlog.Debug(fmt.Sprintf("ext: %d has been removed", extID))
				delete(s.streams, extID)
				continue
			}
			if stream, ok := s.streams[extID]; ok {
				if err := stream.Send(msg); err != nil {
					xlog.Error(fmt.Sprintf("send heartbeat message fail, ext: %d: %s", extID, err.Error()))
					delete(s.streams, extID)
				}
			} else {
				xlog.Debug(fmt.Sprintf("heartbeat stream not found, skip send message, ext: %d", extID))
			}
		case <-keepAliveTicker.C:
			for extID, stream := range s.streams {
				exts, _ := s.extInfoer.GetExtent(context.Background(), 0, 0, extID) // Ignore error here.
				if exts == nil {
					xlog.Debug(fmt.Sprintf("ext: %d has been removed", extID))
					delete(s.streams, extID)
					continue
				}
				if err := stream.Send(keepAlive); err != nil {
					xlog.Error(fmt.Sprintf("send keepalive heartbeat message fail, ext: %d: %s", extID, err.Error()))
					delete(s.streams, extID)
				}
			}
		case <-s.hbStreamCtx.Done():
			return
		}
	}
}

// Close closes background running.
func (s *ExtStream) Close() {
	s.hbStreamCancel()
	s.wg.Wait()
}

// BindStream binds a stream with a specified extent.
func (s *ExtStream) BindStream(extID uint32, stream ExtentStream) {
	update := extStreamUpdate{
		extentID: extID,
		stream:   stream,
	}
	select {
	case s.streamCh <- update:
	case <-s.hbStreamCtx.Done():
	}
}

// SendMsg sends a message to related extent.
func (s *ExtStream) SendMsg(ext *metapb.Extent) {

	msg := new(keeperpb.ExtentHeartbeatResponse)
	msg.Header = &keeperpb.ResponseHeader{BoxId: s.boxID, ClusterId: s.clusterID}
	msg.Extent = ext

	select {
	case s.msgCh <- msg:
	case <-s.hbStreamCtx.Done():
	}
}

// SendErr sends a error message to related extent.
func (s *ExtStream) SendErr(errCode uint32, errMsg string) {
	msg := &keeperpb.ExtentHeartbeatResponse{
		Header: &keeperpb.ResponseHeader{
			BoxId:     s.boxID,
			ClusterId: s.clusterID,
			Error: &keeperpb.Error{
				Code: errCode,
				Msg:  errMsg,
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
func (s *ExtStream) MsgLength() int {
	return len(s.msgCh)
}

// Drain consumes message from msgCh when disable background running.
// For test only.
func (s *ExtStream) Drain(count int) error {
	if s.needRun {
		return errors.New("hbstream running enabled")
	}
	for i := 0; i < count; i++ {
		<-s.msgCh
	}
	return nil
}
