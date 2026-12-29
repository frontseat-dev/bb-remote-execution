package scheduler

import (
	"context"
	"testing"
	"time"

	re "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	rw "github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/resources"
	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/initialsizeclass"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type cancelledLearner struct{ initialsizeclass.Learner }

func (cancelledLearner) Abandoned() {}

func TestSynchronizeWakesAfterBlockedHeadCancelled(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	allow := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	bq := NewInMemoryBuildQueue(nil, clock.SystemClock, uuid.NewRandom, &InMemoryBuildQueueConfiguration{
		GetIdleWorkerSynchronizationInterval: func() time.Duration { return time.Minute },
		WorkerWithNoSynchronizationsTimeout:  time.Minute,
	}, nil, allow, allow, allow, allow)
	if err := bq.RegisterPredeclaredPlatformQueue(digest.EmptyInstanceName, &re.Platform{}, nil, 0, 0, []uint32{0}); err != nil {
		t.Fatal(err)
	}
	q := bq.platformQueues[0].sizeClassQueues[0]
	submit := func(cpu int64, label string) *task {
		bq.enter(time.Now())
		defer bq.leave()
		job := &task{operations: map[*invocation]*operation{}, stageChangeWakeup: make(chan struct{}), demand: resources.Amount{CPU: cpu, Memory: 1}, initialSizeClassLearner: cancelledLearner{},
			desiredState: rw.DesiredState_Executing{Action: &re.Action{DoNotCache: true}, ActionDigest: &re.Digest{Hash: label}}}
		job.newOperation(bq, 0, &q.rootInvocation, false)
		job.schedule(bq)
		return job
	}
	poll := func(slot string) <-chan string {
		result := make(chan string, 1)
		go func() {
			answer, err := bq.Synchronize(ctx, &rw.SynchronizeRequest{WorkerId: map[string]string{"host": "linux", "slot": slot, "cpu": "2", "memoryBytes": "8"}, CurrentState: &rw.CurrentState{WorkerState: &rw.CurrentState_Idle{Idle: &emptypb.Empty{}}}})
			if err != nil {
				result <- err.Error()
				return
			}
			result <- answer.GetDesiredState().GetExecuting().GetActionDigest().GetHash()
		}()
		return result
	}
	submit(1, "first")
	if got := <-poll("one"); got != "first" {
		t.Fatal(got)
	}
	second := poll("two")
	for {
		bq.enter(time.Now())
		ready := len(q.rootInvocation.idleSynchronizingWorkers) > 0
		bq.leave()
		if ready {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	blocked := submit(2, "blocked")
	// A normal idle reply must not forfeit the worker's priority
	// between long polls.
	bq.enter(time.Now())
	bq.configuration.GetIdleWorkerSynchronizationInterval = func() time.Duration { return 0 }
	bq.leave()
	if got := <-poll("three"); got != "" {
		t.Fatal(got)
	}
	bq.enter(time.Now())
	retained := q.blocked
	bq.leave()
	if retained != 2 {
		t.Fatalf("waiting slots after poll timeout: %d", retained)
	}
	next := submit(1, "next")
	bq.enter(time.Now())
	if next.currentWorker != nil || blocked.currentWorker != nil || !q.rootInvocation.isQueued() {
		bq.leave()
		t.Fatal("incorrect admission")
	}
	blocked.complete(bq, &re.ExecuteResponse{Status: status.New(codes.Canceled, "cancelled").Proto()}, false)
	bq.leave()
	if got := <-second; got != "next" {
		t.Fatal(got)
	}
}
