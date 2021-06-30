package server

import "sync"

// metaCache is the cache of meta.
// Avoiding accessing state-machine through consensus algorithm too frequently.
//
// It's only designed for eliminating keeping sending message to state-machine
// which it already know. e.g., a broken disk has been recorded in and there is
// a offline job for it.
//
// I don't want it to be a full-featured cache, the state-machine is in the memory,
// and could provide the newest data. It's ridiculous to add an extra cache layer on it,
// using memory for speeding up memory?
type metaCache struct {
	diskIsOffline sync.Map // disk_id : is_in_offline_job
}

func newMetaCache() *metaCache {
	return new(metaCache)
}

func (c *metaCache) isDiskOffline(diskID string) bool {

	_, ok := c.diskIsOffline.Load(diskID)
	return ok
}

func (c *metaCache) addDiskOffline(diskID string) {
	c.diskIsOffline.Store(diskID, true)
}
