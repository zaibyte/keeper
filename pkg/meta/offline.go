package meta

import (
	"fmt"

	"github.com/zaibyte/keeper/pkg/diskpicker"
	"github.com/zaibyte/keeper/pkg/diskpicker/filter"
	"github.com/zaibyte/zaipkg/extutil"
	"github.com/zaibyte/zaipkg/orpc"
	"github.com/zaibyte/zaipkg/uid"
	"github.com/zaibyte/zaipkg/xerrors"
	"github.com/zaibyte/zaipkg/xlog"
	"github.com/zaibyte/zaipkg/xmath/xrand"
	"github.com/zaibyte/zproto/pkg/metapb"

	"github.com/templexxx/tsc"
)

// GenOfflineExecParams generates offline execution params.
// It uses stmpb directly (not behave the way meta.Client does), just for making things easier.
// Sorry for the mess :P
func GenOfflineExecParams(offParams *metapb.OfflinePrepareParams, prepareRet *OfflinePrepareRet,
	minDiskSpace uint64, isolationLvls []string, replicas int, extDiskSize map[uint16]uint64) (*metapb.OfflineExecParams, error) {

	zBufs := prepareRet.ZBufs

	now := tsc.UnixNano()

	// Actually we should jump over the offline device.
	picker := diskpicker.New(zBufs, minDiskSpace, isolationLvls)

	excluded := make(map[string]struct{})

	insID := offParams.Device.GetInstanceId()

	disksExts := prepareRet.DeviceExts[offParams.Device.GetInstanceId()]

	for diskID := range disksExts.Exts {
		excluded[diskID] = struct{}{}
	}

	exf := filter.NewExcludedFilter(excluded)

	diskJob := make([]*metapb.OfflineDiskExecParams, 0, len(disksExts.Exts))

	for diskID, diskExts := range disksExts.Exts {

		changedExts := make([]*metapb.Extent, 0, len(disksExts.Exts)*(replicas+1)) // replicas, clone_job dst.

		for _, ext := range diskExts.Set {

			state := metapb.ExtentState_Extent_Broken
			if offParams.Reason == metapb.OfflineReason_Offline_OP {
				state = metapb.ExtentState_Extent_Sealed
			}
			extutil.SetState(ext, state)
			changedExts = append(changedExts, ext)

			gid := uid.GetGroupID(ext.GetId())
			g := prepareRet.Groups[gid]
			coDisks := make([]filter.DiskLocation, 0, 2)

			sealedExts := make([]uint32, 0, len(g.Exts))

			for _, ge := range g.Exts {

				coDisks = append(coDisks, filter.DiskLocation{
					DiskID:     ge.DiskId,
					InstanceID: ge.GetInstanceId(),
				})

				ge.LastUpdate = now

				if ge.Id != ext.Id {
					extutil.SetState(ge, metapb.ExtentState_Extent_Sealed)
				}

				if ge.GetState() == metapb.ExtentState_Extent_Sealed && ge.Id != ext.Id {
					sealedExts = append(sealedExts, ge.Id)
				}
			}

			pDisk := picker.PickOne(uint16(g.GetVersion()), g.GetPreferDisk(), coDisks, exf)
			if pDisk == nil {
				err := xerrors.WithMessage(orpc.ErrBoxFull, "no avail disk for new extent")
				return nil, err
			}

			var seqID uint16 = 0
			for i := 1; i < uid.MaxGroupSeq; i++ {
				_, ok := g.Exts[uid.MakeExtID(g.Id, uint16(i))]
				if !ok {
					seqID = uint16(i)
					break
				}
			}
			if seqID == 0 {
				err := xerrors.WithMessage(orpc.ErrBoxFull, fmt.Sprintf("no avail seq_id for group: %d", gid))
				xlog.Error(err.Error())
				return nil, err
			}

			cloneDst := &metapb.Extent{
				Id:         uid.MakeExtID(gid, seqID),
				State:      metapb.ExtentState_Extent_Clone,
				DiskId:     pDisk.Id,
				InstanceId: pDisk.InstanceId,
				CloneJob: &metapb.CloneJob{
					IsSource: false,
					State:    metapb.CloneJobState_CloneJob_Init,
				},
				LastUpdate: now,
			}

			cloneSrc := g.Exts[sealedExts[xrand.Int63n(int64(len(sealedExts)))]]
			cloneSrc.CloneJob = &metapb.CloneJob{
				IsSource: true,
				State:    metapb.CloneJobState_CloneJob_Init,
			}

			changedExts = append(changedExts, cloneDst)
			changedExts = append(changedExts, cloneSrc)

			pDisk.Size += extDiskSize[uint16(g.GetVersion())]
		}

		diskJob = append(diskJob, &metapb.OfflineDiskExecParams{
			Job: &metapb.OfflineJob{
				State:    metapb.OfflineState_Offline_Init,
				SonTotal: uint64(len(diskExts.Set)),
				Params: &metapb.OfflinePrepareParams{
					Device: &metapb.DeviceScope{
						Name:       metapb.DeviceName_Device_Disk,
						DeviceId:   diskID,
						InstanceId: insID,
					},
					Reason: offParams.Reason,
				},
				LastUpdate: now,
			},
			Exts: changedExts,
		})
	}

	var zBufJob *metapb.OfflineJob = nil
	if offParams.Device.Name == metapb.DeviceName_Device_ZBuf {
		zBufJob = &metapb.OfflineJob{
			State:    metapb.OfflineState_Offline_Init,
			SonTotal: uint64(len(disksExts.Exts)),
			Params: &metapb.OfflinePrepareParams{
				Device: &metapb.DeviceScope{
					Name:       metapb.DeviceName_Device_ZBuf,
					DeviceId:   insID,
					InstanceId: insID,
				},
				Reason: offParams.Reason,
			},
			LastUpdate: now,
		}
	}

	return &metapb.OfflineExecParams{
		ZBuf_Job: zBufJob,
		DiskJob:  diskJob,
		Version:  prepareRet.Version,
	}, nil
}
