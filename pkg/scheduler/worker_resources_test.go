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

func TestBackfillDrainsForHeadAfterBoundedBypasses(t *testing.T) {
	bq := &InMemoryBuildQueue{}
	q := &sizeClassQueue{}
	busy, idle := &worker{}, &worker{}
	limit := resources.Amount{CPU: 9, Memory: 16}
	bq.registerSlot(busy, q, "linux", limit)
	bq.registerSlot(idle, q, "linux", limit)
	if !busy.reserve(&task{demand: resources.Amount{CPU: 8, Memory: 14}}) {
		t.Fatal("initial reservation")
	}
	job := func(cpu, memory int64) *operation {
		return &operation{task: &task{demand: resources.Amount{CPU: cpu, Memory: memory}}}
	}
	head, tooBig, small, preferred := job(9, 4), job(1, 3), job(1, 1), job(1, 2)
	head.task.expectedDuration = 4
	tooBig.task.expectedDuration = 3
	preferred.task.expectedDuration = 2
	small.task.expectedDuration = 1
	// Heap order only constrains parents. The best fit is below a task
	// that needs too much memory, after another candidate that fits.
	jobs := queuedOperationsHeap{head, tooBig, small, preferred}
	for i := 0; i < maxBackfills; i++ {
		if got := idle.reserveQueued(jobs); got != preferred.task {
			t.Fatalf("backfill %d did not respect memory and ordering", i)
		}
		idle.releaseSlot()
	}
	if idle.reserveQueued(jobs) != nil {
		t.Fatal("kept admitting small tasks instead of draining")
	}
	busy.releaseSlot()
	if idle.reserveQueued(jobs) != head.task {
		t.Fatal("head did not start once capacity was available")
	}
	idle.releaseSlot()
}

func TestBackfillRespectsWaiterOnAnotherQueue(t *testing.T) {
	bq := &InMemoryBuildQueue{}
	first, second := &worker{}, &worker{}
	limit := resources.Amount{CPU: 2, Memory: 8}
	bq.registerSlot(first, &sizeClassQueue{}, "linux", limit)
	bq.registerSlot(second, &sizeClassQueue{}, "linux", limit)
	first.waitForCapacity()
	jobs := queuedOperationsHeap{{task: &task{demand: limit}}, {task: &task{demand: resources.Amount{CPU: 1, Memory: 1}}}}
	if second.reserveQueued(jobs) != nil || !first.reserve(jobs[0].task) {
		t.Fatal("backfill bypassed an older waiter")
	}
	first.releaseSlot()
}

// Two four-CPU jobs leave one CPU for lint on a nine-CPU host.
func packedQueue(tb testing.TB, ahead int) (*InMemoryBuildQueue, *worker, queuedOperationsHeap) {
	tb.Helper()
	bq := &InMemoryBuildQueue{}
	q := &sizeClassQueue{}
	limit := resources.Amount{CPU: 9, Memory: 26 << 30}
	cargo := resources.Amount{CPU: 4, Memory: 8 << 30}
	for range 2 {
		slot := &worker{}
		bq.registerSlot(slot, q, "linux", limit)
		if !slot.reserve(&task{demand: cargo}) {
			tb.Fatal("could not occupy both compile slots")
		}
	}
	idle := &worker{}
	bq.registerSlot(idle, q, "linux", limit)
	jobs := make(queuedOperationsHeap, ahead+1)
	for i := range ahead {
		jobs[i] = &operation{task: &task{demand: cargo, expectedDuration: 1}}
	}
	jobs[ahead] = &operation{task: &task{demand: resources.Default()}}
	return bq, idle, jobs
}

func TestBackfillWindow(t *testing.T) {
	for _, ahead := range []int{53, backfillWindow - 1, backfillWindow} {
		_, idle, jobs := packedQueue(t, ahead)
		got := idle.reserveQueued(jobs)
		if ahead < backfillWindow {
			if got != jobs[ahead].task {
				t.Fatalf("lint behind %d compile jobs did not start", ahead)
			}
			idle.releaseSlot()
		} else if got != nil || jobs[0].backfills != 0 {
			t.Fatal("scanned past the window or charged an unsuccessful search")
		}
	}
}

func BenchmarkBackfill(b *testing.B) {
	_, idle, jobs := packedQueue(b, 53)
	b.ReportAllocs()
	for b.Loop() {
		jobs[0].backfills = 0
		if idle.reserveQueued(jobs) != jobs[53].task {
			b.Fatal("no backfill")
		}
		idle.releaseSlot()
	}
}

func TestBackfillProtectsNextRelease(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cpu, memory int64
		allow       bool
	}{
		{"either compile frees enough", 4, 8, true},
		{"one compile frees too little CPU", 3, 8, false},
		{"one compile frees too little memory", 4, 7, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bq, q := &InMemoryBuildQueue{}, &sizeClassQueue{}
			a, b, idle := &worker{}, &worker{}, &worker{}
			limit := resources.Amount{CPU: 9, Memory: 17}
			for _, w := range []*worker{a, b, idle} {
				bq.registerSlot(w, q, "host", limit)
			}
			head := &operation{task: &task{demand: resources.Amount{CPU: 4, Memory: 8}}, backfills: maxBackfills}
			small := &operation{task: &task{demand: resources.Amount{CPU: 1, Memory: 1}}}
			jobs := queuedOperationsHeap{head, small}
			if !a.reserve(&task{demand: resources.Amount{CPU: tc.cpu, Memory: tc.memory}}) || !b.reserve(&task{demand: resources.Amount{CPU: 8 - tc.cpu, Memory: 16 - tc.memory}}) {
				t.Fatal("setup")
			}
			for range 300 {
				got := idle.reserveQueued(jobs)
				if !tc.allow {
					if got != nil {
						t.Fatal("would delay the head")
					}
					return
				}
				if got != small.task || head.backfills != maxBackfills {
					t.Fatal("lost safe capacity or overflowed bypass count")
				}
				idle.releaseSlot()
			}
			if idle.reserveQueued(jobs) != small.task {
				t.Fatal("no backfill")
			}
			a.releaseSlot()
			if a.reserveQueued(jobs) != head.task {
				t.Fatal("head did not start at next release")
			}
		})
	}
}

func TestBackfillKeepsLastCompatibleSlot(t *testing.T) {
	bq := &InMemoryBuildQueue{}
	busy, idle := &worker{}, &worker{}
	limit := resources.Amount{CPU: 5, Memory: 10}
	bq.registerSlot(busy, &sizeClassQueue{}, "host", limit)
	bq.registerSlot(idle, &sizeClassQueue{}, "host", limit)
	head := &operation{task: &task{demand: resources.Amount{CPU: 4, Memory: 4}}, backfills: maxBackfills}
	if !busy.reserve(&task{demand: head.task.demand}) {
		t.Fatal("setup")
	}
	idle.waitForCapacity()
	jobs := queuedOperationsHeap{head, {task: &task{demand: resources.Amount{CPU: 1, Memory: 1}}}}
	if idle.reserveQueued(jobs) != nil || !idle.waiting {
		t.Fatal("lost the only slot that can run the head")
	}
	busy.releaseSlot()
	if idle.reserveQueued(jobs) != head.task {
		t.Fatal("lost the host turn")
	}
}

func TestBackfillKeepsHostTurnAcrossQueues(t *testing.T) {
	for _, otherFirst := range []bool{true, false} {
		bq, idle, jobs := packedQueue(t, 1)
		q := idle.host.slots[idle]
		other, peer := &worker{}, &worker{}
		bq.registerSlot(other, &sizeClassQueue{}, idle.hostName, idle.limit)
		bq.registerSlot(peer, q, idle.hostName, idle.limit)
		idle.waitForCapacity()
		if otherFirst {
			other.waitForCapacity()
			peer.waitForCapacity()
		} else {
			peer.waitForCapacity()
			other.waitForCapacity()
		}
		jobs[0].backfills = maxBackfills
		got := idle.reserveQueued(jobs)
		if otherFirst {
			if got != nil || !idle.hasTurn() {
				t.Fatal("forfeited the next release to a different queue")
			}
		} else if got != jobs[1].task || !peer.hasTurn() {
			t.Fatal("same queue retains priority and can use spare CPU")
		} else {
			for slot := range idle.host.slots {
				if slot != idle && slot.reserved.CPU != 0 {
					slot.releaseSlot()
					break
				}
			}
			if peer.reserveQueued(jobs) != jobs[0].task {
				t.Fatal("waiting peer could not start the head")
			}
		}
	}
}

func BenchmarkBackfillAfterLimit(b *testing.B) {
	bq, idle, jobs := packedQueue(b, 53)
	peer := &worker{}
	bq.registerSlot(peer, idle.host.slots[idle], idle.hostName, idle.limit)
	bq.registerSlot(&worker{}, &sizeClassQueue{}, idle.hostName, idle.limit)
	idle.waitForCapacity()
	peer.waitForCapacity()
	jobs[0].backfills = maxBackfills
	for b.Loop() {
		if idle.reserveQueued(jobs) != jobs[53].task {
			b.Fatal("no safe backfill")
		}
		idle.releaseSlot()
		idle.waitForCapacity()
		peer, idle = idle, peer
	}
}

func TestBackfillDrainsForNewLimit(t *testing.T) {
	bq, idle, jobs := packedQueue(t, 1)
	peer := &worker{}
	limit := idle.limit
	limit.CPU++
	bq.registerSlot(peer, idle.host.slots[idle], idle.hostName, limit)
	idle.waitForCapacity()
	peer.waitForCapacity()
	jobs[0].backfills = maxBackfills
	if idle.reserveQueued(jobs) != nil {
		t.Fatal("kept old capacity live while the next worker needs a new limit")
	}
}
