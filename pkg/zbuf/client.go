package zbuf

import "time"

// Client provides abilities to access ZBuf server with its addresses.
type Client interface {
	PutObj(reqid uint64, oid uint64, extID uint32, objData []byte, timeout time.Duration) error
	// GetObj gets object from the ZBuf node which Client connected.
	GetObj(reqid uint64, oid uint64, extID uint32, objData []byte, isClone bool, timeout time.Duration) error
	// DeleteObj deletes object in the ZBuf node which Client connected.
	DeleteObj(reqid uint64, oid uint64, extID uint32, timeout time.Duration) error
	// DeleteBatch deletes multi objects in a single RPC call.
	DeleteBatch(reqid uint64, oids []uint64, extID uint32, timeout time.Duration) error
}
