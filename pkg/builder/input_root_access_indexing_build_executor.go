package builder

import (
	"context"
	"log"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type inputRootAccessIndexingBuildExecutor struct {
	BuildExecutor
	actionCache             blobstore.BlobAccess[*remoteexecution.ActionResult]
	maximumIndexSize        int
	maximumMessageSizeBytes int
}

// NewInputRootAccessIndexingBuildExecutor creates a decorator for
// BuildExecutor that indexes actions whose input root accesses were
// recorded, and whose results were stored in the Action Cache, by
// their weak key. The index is an inputrootaccess.WeakIndex message,
// stored in the Action Cache under the weak key, as part of the
// auxiliary metadata of an otherwise empty ActionResult. It holds the
// digests of up to maximumIndexSize actions, the most recently executed
// first.
//
// This decorator should wrap the BuildExecutor created by
// NewCachingBuildExecutor(), so that actions are only indexed after
// their results have been stored in the Action Cache.
//
// Updates to the index are not atomic. If multiple workers update the
// same index at the same time, some of their updates may get lost.
// Failing to update the index does not cause the action to fail.
func NewInputRootAccessIndexingBuildExecutor(base BuildExecutor, actionCache blobstore.BlobAccess[*remoteexecution.ActionResult], maximumIndexSize, maximumMessageSizeBytes int) BuildExecutor {
	return &inputRootAccessIndexingBuildExecutor{
		BuildExecutor:           base,
		actionCache:             actionCache,
		maximumIndexSize:        maximumIndexSize,
		maximumMessageSizeBytes: maximumMessageSizeBytes,
	}
}

func (be *inputRootAccessIndexingBuildExecutor) Execute(ctx context.Context, filePool pool.FilePool, monitor access.UnreadDirectoryMonitor, digestFunction digest.Function, request *remoteworker.DesiredState_Executing, executionStateUpdates chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
	response := be.BuildExecutor.Execute(ctx, filePool, monitor, digestFunction, request, executionStateUpdates)

	// Only index actions whose results were stored in the Action
	// Cache, as clients can't use the index otherwise.
	if action := request.Action; !eligibleForObservedReuse(action) || !executeResponseIsSuccessful(response) {
		return response
	}
	for _, auxiliaryMetadata := range response.Result.GetExecutionMetadata().GetAuxiliaryMetadata() {
		var recordReference inputrootaccess.RecordReference
		if auxiliaryMetadata.MessageIs(&recordReference) {
			if err := auxiliaryMetadata.UnmarshalTo(&recordReference); err != nil {
				log.Printf("Failed to extract input root access record reference: %s", err)
			} else if recordReference.WeakKeyDigest == nil {
				continue
			} else if expected, err := GetInputRootAccessWeakKey(digestFunction, request.Action, virtual.InputRootAccessRecorderVersion); err != nil || !proto.Equal(expected.GetProto(), recordReference.WeakKeyDigest) {
				log.Printf("Ignoring mismatched input root access weak key")
			} else if err := be.index(ctx, digestFunction, request.ActionDigest, &recordReference); err != nil {
				log.Printf("Failed to index action %s: %s", request.ActionDigest.GetHash(), err)
			}
		}
	}
	return response
}

func (be *inputRootAccessIndexingBuildExecutor) index(ctx context.Context, digestFunction digest.Function, actionDigest *remoteexecution.Digest, recordReference *inputrootaccess.RecordReference) error {
	if _, err := digestFunction.NewDigestFromProto(actionDigest); err != nil {
		return util.StatusWrap(err, "Invalid action digest")
	}
	if _, err := digestFunction.NewDigestFromProto(recordReference.RecordDigest); err != nil {
		return util.StatusWrap(err, "Invalid record digest")
	}
	weakKey, err := digestFunction.NewDigestFromProto(recordReference.WeakKeyDigest)
	if err != nil {
		return util.StatusWrap(err, "Invalid weak key")
	}

	// The command timeout has ended. A slow optional update must not
	// monopolize a worker after it has stored the exact result.
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	// Obtain the existing index, if any. An entry under the weak key
	// that is not an index is replaced.
	var oldIndex inputrootaccess.WeakIndex
	if actionResult, err := be.actionCache.Get(ctx, weakKey); err == nil {
		for _, auxiliaryMetadata := range actionResult.GetExecutionMetadata().GetAuxiliaryMetadata() {
			if auxiliaryMetadata.MessageIs(&oldIndex) {
				if err := auxiliaryMetadata.UnmarshalTo(&oldIndex); err != nil {
					// A failed unmarshal may have populated a partial index.
					oldIndex.Reset()
				}
				break
			}
		}
	} else if status.Code(err) != codes.NotFound {
		return util.StatusWrap(err, "Failed to obtain existing index")
	}

	// Place the action in front, removing any earlier occurrence of
	// it, and discard the oldest actions. Each action keeps its record,
	// or an empty digest where the index did not say it, as one written
	// by a worker that did not.
	oldRecordDigests := oldIndex.RecordDigests
	if len(oldRecordDigests) != len(oldIndex.ActionDigests) {
		oldRecordDigests = nil
	}
	newIndex := inputrootaccess.WeakIndex{
		ActionDigests: []*remoteexecution.Digest{actionDigest},
		RecordDigests: []*remoteexecution.Digest{recordReference.RecordDigest},
	}
	for i, oldActionDigest := range oldIndex.ActionDigests {
		if len(newIndex.ActionDigests) >= be.maximumIndexSize {
			break
		}
		if !proto.Equal(oldActionDigest, actionDigest) {
			oldRecordDigest := &remoteexecution.Digest{}
			if oldRecordDigests != nil {
				oldRecordDigest = oldRecordDigests[i]
			}
			newIndex.ActionDigests = append(newIndex.ActionDigests, oldActionDigest)
			newIndex.RecordDigests = append(newIndex.RecordDigests, oldRecordDigest)
		}
	}
	if proto.Equal(&oldIndex, &newIndex) {
		// The index would not change.
		return nil
	}

	// Discard the oldest actions until the index fits in a message
	// that can be read back, so that it is not lost whole.
	var newActionResult *remoteexecution.ActionResult
	for {
		newIndexAny, err := anypb.New(&newIndex)
		if err != nil {
			return util.StatusWrap(err, "Failed to marshal index")
		}
		newActionResult = &remoteexecution.ActionResult{
			ExecutionMetadata: &remoteexecution.ExecutedActionMetadata{
				AuxiliaryMetadata: []*anypb.Any{newIndexAny},
			},
		}
		if proto.Size(newActionResult) <= be.maximumMessageSizeBytes || len(newIndex.ActionDigests) == 1 {
			break
		}
		newIndex.ActionDigests = newIndex.ActionDigests[:len(newIndex.ActionDigests)-1]
		newIndex.RecordDigests = newIndex.RecordDigests[:len(newIndex.RecordDigests)-1]
	}
	if err := be.actionCache.Put(ctx, weakKey, newActionResult); err != nil {
		return util.StatusWrap(err, "Failed to store index")
	}
	return nil
}
