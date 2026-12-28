package builder

import (
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
)

// inputRootAccessWeakKeyDomain distinguishes the preimage of a weak key
// from any other data that is hashed.
const inputRootAccessWeakKeyDomain = "buildbarn.inputrootaccess.WeakKey"

// GetInputRootAccessWeakKeyPreimage returns the data from which the
// weak key of an action whose input root accesses are recorded is
// computed. The weak key identifies everything that determines what
// the action does, except its input root: its Command, its platform,
// its instance name and the version of the recorder.
//
// The preimage is a zero byte, followed by the following strings, each
// prefixed by its length in bytes, encoded as an unsigned varint:
//
//   - "buildbarn.inputrootaccess.WeakKey",
//   - the version of the recorder (e.g., "v1"),
//   - the instance name of the action,
//   - the name of the digest function in lowercase (e.g., "sha256"),
//   - the hash of the action's Command digest, in hexadecimal,
//   - the size of the action's Command digest, in decimal,
//   - the number of properties of the action's platform, in decimal,
//   - the name and value of each property of the platform, in the
//     order in which they appear in the Action message.
//
// The leading zero byte ensures that the preimage is never a valid
// Protobuf message, so that no Action can have a weak key as its
// digest.
//
// The matching test pins a worked example shared with Frontseat.
func GetInputRootAccessWeakKeyPreimage(digestFunction digest.Function, action *remoteexecution.Action, recorderVersion string) ([]byte, error) {
	// The v1 key does not encode salt. Never collapse different
	// execution environments into a single list of reusable results.
	if !eligibleForObservedReuse(action) {
		return nil, errors.New("action is ineligible for observed reuse")
	}
	commandDigest, err := digestFunction.NewDigestFromProto(action.GetCommandDigest())
	if err != nil {
		return nil, util.StatusWrap(err, "Invalid command digest")
	}
	properties := action.GetPlatform().GetProperties()
	fields := []string{
		inputRootAccessWeakKeyDomain,
		recorderVersion,
		digestFunction.GetInstanceName().String(),
		strings.ToLower(digestFunction.GetEnumValue().String()),
		commandDigest.GetHashString(),
		strconv.FormatInt(commandDigest.GetSizeBytes(), 10),
		strconv.Itoa(len(properties)),
	}
	for _, property := range properties {
		fields = append(fields, property.Name, property.Value)
	}

	preimage := []byte{0}
	for _, field := range fields {
		preimage = binary.AppendUvarint(preimage, uint64(len(field)))
		preimage = append(preimage, field...)
	}
	return preimage, nil
}

// GetInputRootAccessWeakKey returns the weak key of an action whose
// input root accesses are recorded: the digest of the preimage that is
// returned by GetInputRootAccessWeakKeyPreimage(), computed using the
// action's digest function.
func GetInputRootAccessWeakKey(digestFunction digest.Function, action *remoteexecution.Action, recorderVersion string) (digest.Digest, error) {
	preimage, err := GetInputRootAccessWeakKeyPreimage(digestFunction, action, recorderVersion)
	if err != nil {
		return digest.BadDigest, err
	}
	generator := digestFunction.NewGenerator(int64(len(preimage)))
	if _, err := generator.Write(preimage); err != nil {
		return digest.BadDigest, err
	}
	return generator.Sum(), nil
}

func eligibleForObservedReuse(action *remoteexecution.Action) bool {
	return action != nil && len(action.Salt) == 0 && !action.DoNotCache
}
