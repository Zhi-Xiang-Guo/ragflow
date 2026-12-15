package service

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

func TestLockDocumentIngestionCanceledBatchReleasesItsPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release, err := LockDocumentIngestion(t.Context(), "b")
		if err != nil {
			t.Fatal(err)
		}
		defer release()

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			unlock, err := LockDocumentIngestion(ctx, "b", "a", "a")
			if unlock != nil {
				unlock()
			}
			done <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled batch: %v", err)
		}
		// Both the canceled prefix and the duplicate must be safe to acquire.
		releaseA, err := LockDocumentIngestion(t.Context(), "a", "a")
		if err != nil {
			t.Fatal(err)
		}
		releaseA()
	})
}
