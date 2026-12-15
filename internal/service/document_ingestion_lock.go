package service

import (
	"context"
	"slices"
	"sync"
)

// A status switch must check the task before writing to the document store.
// Keep new runs out until the switch commits or compensates. Use a separate
// lock from the projection lock: repairing a pending projection takes that
// lock itself. No SQL transaction is kept open while the store is busy.
var documentIngestionLocks sync.Map // document ID -> chan struct{}

// LockDocumentIngestion coordinates status switches with admission of a new
// parse in this server. Different documents can proceed independently.
func LockDocumentIngestion(ctx context.Context, ids ...string) (func(), error) {
	// Acquire overlapping batches in the same order. Never wait on our own ID.
	ordered := slices.Clone(ids)
	slices.Sort(ordered)
	ordered = slices.Compact(ordered)
	done := make(chan struct{})
	held := 0
	unlock := func() {
		for _, id := range ordered[:held] {
			documentIngestionLocks.Delete(id)
		}
		close(done)
	}
	for _, id := range ordered {
		for {
			if err := ctx.Err(); err != nil {
				unlock()
				return nil, err
			}
			owner, busy := documentIngestionLocks.LoadOrStore(id, done)
			if !busy {
				held++
				break
			}
			select {
			case <-owner.(chan struct{}):
			case <-ctx.Done():
				unlock()
				return nil, ctx.Err()
			}
		}
	}
	return unlock, nil
}
