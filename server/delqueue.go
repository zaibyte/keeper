package server

// DelQueue provides the ability to delete objects.
type DelQueue interface {
	// Push adds oids to DelQueue.
	Push(oids []uint64)
	// GetPending gets the count of objects which are waiting in the DelQueue.
	GetPending() uint64
}

// DelQueueAsync implements DelQueue.
// It'll delete objects in async way.
type DelQueueAsync struct {
}

func (d *DelQueueAsync) Push(oids []uint64) {
	panic("implement me")
}

func (d *DelQueueAsync) GetPending() uint64 {
	panic("implement me")
}
