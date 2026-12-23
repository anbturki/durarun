package inprocqueue_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/internal/adapter/inprocqueue"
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
