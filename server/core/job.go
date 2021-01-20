package core

import (
	"sync/atomic"

	"g.tesamc.com/IT/zaipkg/config"
)

type JobsInfo struct {
	NextID uint64
}

type JobInfo struct {
}

func NewJobsInfo() *JobsInfo {
	return &JobsInfo{}
}

func (j *JobsInfo) GetNextID() (uint64, error) {
	return atomic.AddUint64(&j.NextID, 1), nil
}

//
type JobConfig struct {
	// NormalWorkers is the concurrency number of write buffer's repair job.
	// Each job means repair one extents.
	// Default: 3
	NormalWorkers int `toml:"normal_workers"`
}

const defaultNormalWorkers = 3

func (c *JobConfig) adjust() {
	config.Adjust(&c.NormalWorkers, defaultNormalWorkers)
}

// TODO disk/extent/group status ok sealed broken repairing
// TODO job should add a field 'startTS'
type Job struct {
	ID       int64  `json:"id"`
	ParentID int64  `json:"parent_id"`
	Type     int    `json:"type"`
	SonCnt   int64  `json:"son_cnt"`
	Status   int    `json:"status"`
	Details  string `json:"details"` // Details explains the job state details.
}

const (
	repairBuf = iota
	repairBufTiny
	repairStore

	dropNode
	dropDisk

	makeStoreExt
	makeStoreParity
	pullStoreExt
)
