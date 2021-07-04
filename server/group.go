package server

import (
	"context"
	"fmt"
	"time"

	"g.tesamc.com/IT/keeper/pkg/config"
	"g.tesamc.com/IT/keeper/pkg/diskpicker"
	"g.tesamc.com/IT/keeper/pkg/diskpicker/filter"
	"g.tesamc.com/IT/keeper/pkg/meta"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zproto/pkg/metapb"

	"github.com/templexxx/tsc"
)

const (
	defaultGroupCheckingInterval = 10 * time.Minute
	lowCap                       = 0.3 // total_writable_avail < ext_size * writable * lowCap
)

func (s *Server) startMakingGroups() {

	defer s.wg.Done()

	s.makeNewGroup() // Before waiting interval, checking at starting.

	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	ticker := time.NewTicker(defaultGroupCheckingInterval)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.makeNewGroup()
		}
	}
}

func (s *Server) makeNewGroup() {

	s.metaLock.Lock()
	defer s.metaLock.Unlock()

	prepare, err := s.metaC.PrepareAddGroups(context.Background())
	if err != nil {
		xlog.Warn(fmt.Sprintf("failed to prepare adding groups: %s", err.Error()))
		return
	}

	picker := diskpicker.New(prepare.ZBufs, uint64(s.cfg.ZBuf.MinDiskSpace), s.cfg.ZBuf.Replicas.IsolationLevels)

	replicas := int(s.cfg.ZBuf.Replicas.Replicas)

	cnts := s.calcNewGroupCnt(prepare.Stats)

	groups := make([]*metapb.Group, 0, 32)

	for attr, cnt := range cnts {

		ver, diskT := config.ParseGroupAttr(attr)

		for j := 0; j < int(cnt); j++ {
			group := &metapb.Group{
				Version:    ver,
				Exts:       make(map[uint32]*metapb.Extent),
				State:      metapb.GroupState_Group_ReadWrite,
				PreferDisk: metapb.DiskType(diskT),
			}

			allExtOk := true

			size := s.cfg.ZBuf.Params.ExtsParams[ver].ExtSize

			ls := make([]filter.DiskLocation, 0, replicas)
			for i := 0; i < replicas; i++ {
				d := picker.PickOne(uint16(ver), metapb.DiskType(diskT), ls)
				if d == nil {
					allExtOk = false
					break
				} else {
					ext := &metapb.Extent{
						Id:         uint32(i + 1),
						State:      metapb.ExtentState_Extent_ReadWrite,
						Size_:      size,
						Avail:      size,
						DiskId:     d.Id,
						InstanceId: d.InstanceId,
						LastUpdate: tsc.UnixNano(),
						CloneJob:   nil,
					}
					group.Exts[ext.Id] = ext
					d.Size_ += s.extDiskSize[uint16(ver)]
					ls = append(ls, filter.DiskLocation{
						DiskID:     d.Id,
						InstanceID: d.InstanceId,
					})
				}
			}

			if allExtOk {
				groups = append(groups, group)
			}
		}
	}

	err = s.metaC.AddGroups(context.Background(), groups, prepare.Version)
	if err != nil {
		xlog.Warn(fmt.Sprintf("failed to adding groups: %s", err.Error()))
		return
	}
}

// 1. adding groups until match min writable groups count.
// 2. adding groups until match low capacity.
func (s *Server) calcNewGroupCnt(stats map[uint64]meta.GroupAttrWritableStat) map[uint64]uint32 {

	cnts := make(map[uint64]uint32)

	for attr, stat := range stats {

		exp := s.cfg.ZBuf.MinWritable[config.GroupAttrToStr(attr)]

		if exp-uint32(stat.Cnt) > 0 {
			cnts[attr] = exp - uint32(stat.Cnt)
		}
	}

	for attr, stat := range stats {

		ver, _ := config.ParseGroupAttr(attr)

		expCnt := uint64(s.cfg.ZBuf.MinWritable[config.GroupAttrToStr(attr)])

		extSize := s.cfg.ZBuf.Params.ExtsParams[ver].ExtSize

		lowLvl := uint64(float64(extSize*expCnt) * lowCap)

		if stat.Avail+uint64(cnts[attr])*extSize < lowLvl {
			cnts[attr] += uint32((lowLvl - (stat.Avail + uint64(cnts[attr])*extSize)) / extSize)
		}
	}

	return cnts
}
