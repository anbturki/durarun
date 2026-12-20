package inprocqueue_test

import (
	"testing"

	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/enginetest/porttest"
	"github.com/duraton/durarun/internal/adapter/inprocqueue"
)

func TestQueueContract(t *testing.T) {
	porttest.RunQueueContract(t, func(*testing.T) porttest.QueueBackend {
		return func(t *testing.T) domain.QueueAdapter {
			q := inprocqueue.New()
			t.Cleanup(q.Stop)
			return q
		}
	})
}
