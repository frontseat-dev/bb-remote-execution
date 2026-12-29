package scheduler

import (
	"context"
	"github.com/buildbarn/bb-remote-execution/pkg/resources"
	"google.golang.org/grpc/metadata"
	"testing"
)

func TestResourceHeaders(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		values []string
		ok     bool
	}{
		{nil, true},
		{[]string{"frontseat-cpu", "2", "frontseat-memory-bytes", "1"}, true},
		{[]string{"frontseat-cpu", "2"}, false},
		{[]string{"frontseat-cpu", "0", "frontseat-memory-bytes", "1"}, false},
		{[]string{"frontseat-cpu", "1", "frontseat-memory-bytes", "-1"}, false},
		{[]string{"frontseat-cpu", "2", "frontseat-cpu", "1", "frontseat-memory-bytes", "1"}, false},
	} {
		r, err := requestedResources(metadata.NewIncomingContext(ctx, metadata.Pairs(tc.values...)))
		if (err == nil) != tc.ok || tc.ok && (r.CPU <= 0 || r.Memory <= 0) {
			t.Fatalf("%v: %v %v", tc, r, err)
		}
	}
}

func TestWorkerSlotsShareHostAcrossQueues(t *testing.T) {
	bq := &InMemoryBuildQueue{}
	a, b, c := &worker{}, &worker{}, &worker{}
	limit := resources.Amount{CPU: 4, Memory: 8}
	bq.registerSlot(a, &sizeClassQueue{}, "linux", limit)
	bq.registerSlot(b, &sizeClassQueue{}, "linux", limit)
	bq.registerSlot(c, &sizeClassQueue{}, "darwin", limit)
	compile := &task{demand: resources.Amount{CPU: 3, Memory: 5}}
	if !a.reserve(compile) || b.reserve(compile) || !c.reserve(compile) {
		t.Fatal("host isolation")
	}
	if a.reserve(compile) {
		t.Fatal("slot charged twice")
	}
	// A cancelled task detaches before the worker confirms it stopped.
	a.currentTask = nil
	if b.reserve(compile) {
		t.Fatal("capacity freed before acknowledgement")
	}
	a.releaseSlot()
	if !b.reserve(compile) {
		t.Fatal("worker did not return capacity")
	}
	bq.removeSlot(b)
	if !a.reserve(compile) {
		t.Fatal("stale worker leaked capacity")
	}
	bq.removeSlot(a)
	bq.removeSlot(c)
	if len(bq.hosts) != 0 {
		t.Fatal("host leaked")
	}
}

func TestLargeRequestDrainsHostAcrossQueues(t *testing.T) {
	bq := &InMemoryBuildQueue{}
	a, b := &worker{}, &worker{}
	limit := resources.Amount{CPU: 2, Memory: 8}
	bq.registerSlot(a, &sizeClassQueue{}, "host", limit)
	bq.registerSlot(b, &sizeClassQueue{}, "host", limit)
	small := &task{demand: resources.Amount{CPU: 1, Memory: 1}}
	large := &task{demand: limit}
	if !a.reserve(small) || b.reserve(large) {
		t.Fatal("expected contention")
	}
	b.waitForCapacity()
	a.releaseSlot()
	if a.reserve(small) {
		t.Fatal("new task jumped ahead")
	}
	if !b.reserve(large) {
		t.Fatal("oldest waiter was skipped")
	}
	b.releaseSlot()
	if !a.reserve(small) {
		t.Fatal("waiter did not leave queue")
	}
}
