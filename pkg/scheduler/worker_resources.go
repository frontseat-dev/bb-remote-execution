package scheduler

import (
	"context"
	"strconv"

	"github.com/buildbarn/bb-remote-execution/pkg/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// These optional Execute headers are outside the Action digest. The first
// caller of an in-flight action supplies the estimate for the single run.
func requestedResources(ctx context.Context) (resources.Amount, error) {
	cpu := metadata.ValueFromIncomingContext(ctx, "frontseat-cpu")
	memory := metadata.ValueFromIncomingContext(ctx, "frontseat-memory-bytes")
	if len(cpu) == 0 && len(memory) == 0 {
		return resources.Default(), nil
	}
	if len(cpu) != 1 || len(memory) != 1 {
		return resources.Amount{}, status.Error(codes.InvalidArgument, "expected one frontseat-cpu and frontseat-memory-bytes value")
	}
	return positiveResources(cpu[0], memory[0])
}

func positiveResources(cpu, memory string) (resources.Amount, error) {
	c, ec := strconv.ParseInt(cpu, 10, 64)
	m, em := strconv.ParseInt(memory, 10, 64)
	if ec != nil || em != nil || c <= 0 || m <= 0 {
		return resources.Amount{}, status.Error(codes.InvalidArgument, "CPU and memory bytes must be positive integers")
	}
	return resources.Amount{CPU: c, Memory: m}, nil
}

// All slots with the same host ID share one budget across platform
// queues. Registration, assignment and release hold the queue lock.
type workerHost struct {
	pool    resources.Pool
	waiters []*worker
	slots   map[*worker]*sizeClassQueue
}

func workerLimit(id map[string]string) (resources.Amount, error) {
	cpu, c := id["cpu"]
	mem, m := id["memoryBytes"]
	if !c && !m {
		return resources.Amount{}, nil
	}
	if id["host"] == "" {
		return resources.Amount{}, status.Error(codes.InvalidArgument, "a worker with resource limits needs a host ID")
	}
	return positiveResources(cpu, mem)
}

func (bq *InMemoryBuildQueue) registerSlot(w *worker, scq *sizeClassQueue, name string, limit resources.Amount) {
	if limit.CPU == 0 {
		return
	}
	if bq.hosts == nil {
		bq.hosts = map[string]*workerHost{}
	}
	h := bq.hosts[name]
	if h == nil {
		h = &workerHost{slots: map[*worker]*sizeClassQueue{}}
		bq.hosts[name] = h
	}
	w.host, w.hostName, w.limit = h, name, limit
	h.slots[w] = scq
}

func (w *worker) reserve(t *task) bool {
	if w.host == nil {
		return true
	}
	if w.reserved.CPU != 0 || (len(w.host.waiters) != 0 && w.host.waiters[0] != w) || !w.host.pool.TryAcquire(w.limit, t.demand) {
		return false
	}
	w.reserved = t.demand
	w.withdraw()
	return true
}

// A cancelled operation may still be running. Only free its capacity
// once the worker acknowledges stopping or its registration expires.
func (w *worker) releaseSlot() {
	if w.reserved.CPU == 0 {
		return
	}
	w.host.pool.Release(w.limit, w.reserved)
	w.reserved = resources.Amount{}
	w.host.notify()
}

// Give a blocked slot priority over new arrivals, even from other queues.
// The queue's own invocation order still selects the task for this slot.
func (w *worker) waitForCapacity() {
	if w.host == nil || w.waiting {
		return
	}
	w.waiting = true
	w.host.waiters = append(w.host.waiters, w)
	w.host.slots[w].blocked++
}

func (h *workerHost) notify() {
	if len(h.waiters) > 0 {
		first := h.waiters[0]
		if first.wakeup != nil {
			first.wakeUp(h.slots[first])
		}
	}
}

func (w *worker) withdraw() {
	if !w.waiting {
		return
	}
	h := w.host
	w.waiting = false
	h.slots[w].blocked--
	for i, other := range h.waiters {
		if other == w {
			copy(h.waiters[i:], h.waiters[i+1:])
			h.waiters[len(h.waiters)-1] = nil
			h.waiters = h.waiters[:len(h.waiters)-1]
			if i == 0 {
				h.notify()
			}
			return
		}
	}
	panic("missing worker reservation waiter")
}

func (q *sizeClassQueue) notifyBlocked() {
	if q.blocked == 0 {
		return
	}
	for _, slot := range q.workers {
		if slot.waiting && !q.rootInvocation.isQueued() {
			slot.withdraw()
		}
		if slot.waiting && slot.wakeup != nil {
			slot.wakeUp(q)
		}
	}
}

func (bq *InMemoryBuildQueue) removeSlot(w *worker) {
	if h := w.host; h != nil {
		w.withdraw()
		delete(h.slots, w)
		w.releaseSlot()
		if len(h.slots) == 0 {
			delete(bq.hosts, w.hostName)
		}
	}
}

func (t *task) enqueueForWorker(bq *InMemoryBuildQueue, scq *sizeClassQueue) {
	t.registerQueuedStageStarted(bq, &scq.tasksScheduledQueue)
	for _, o := range t.operations {
		o.enqueue()
	}
}
