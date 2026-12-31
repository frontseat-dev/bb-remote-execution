package builder_test

import (
	"encoding/hex"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/proto"
)

func TestGetInputRootAccessWeakKey(t *testing.T) {
	digestFunction := digest.MustNewFunction("frontseat/b", remoteexecution.DigestFunction_SHA256)
	action := &remoteexecution.Action{
		CommandDigest: &remoteexecution.Digest{
			Hash:      "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90",
			SizeBytes: 142,
		},
		InputRootDigest: &remoteexecution.Digest{
			Hash:      "7777777777777777777777777777777777777777777777777777777777777777",
			SizeBytes: 42,
		},
		Platform: &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "OSFamily", Value: "linux"},
				{Name: "observe", Value: "v2"},
			},
		},
	}

	t.Run("Preimage", func(t *testing.T) {
		// This is the example in
		// doc/input_root_access_recording.md.
		preimage, err := builder.GetInputRootAccessWeakKeyPreimage(digestFunction, action, "v2")
		require.NoError(t, err)
		require.Equal(
			t,
			"00"+
				"21"+hex.EncodeToString([]byte("buildbarn.inputrootaccess.WeakKey"))+
				"02"+hex.EncodeToString([]byte("v2"))+
				"0b"+hex.EncodeToString([]byte("frontseat/b"))+
				"06"+hex.EncodeToString([]byte("sha256"))+
				"40"+hex.EncodeToString([]byte("a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"))+
				"03"+hex.EncodeToString([]byte("142"))+
				"01"+hex.EncodeToString([]byte("2"))+
				"08"+hex.EncodeToString([]byte("OSFamily"))+
				"05"+hex.EncodeToString([]byte("linux"))+
				"07"+hex.EncodeToString([]byte("observe"))+
				"02"+hex.EncodeToString([]byte("v2")),
			hex.EncodeToString(preimage),
		)

		// The preimage can never be mistaken for an Action.
		require.Error(t, proto.Unmarshal(preimage, &remoteexecution.Action{}))
	})

	weakKey, err := builder.GetInputRootAccessWeakKey(digestFunction, action, "v2")
	require.NoError(t, err)

	t.Run("Digest", func(t *testing.T) {
		require.Equal(t, digest.MustNewDigest("frontseat/b", remoteexecution.DigestFunction_SHA256, "72a7273908d4a1e21ec8d88bf1b48652d6c777e714765b8f833f5c9f70beef8a", 154), weakKey)
	})

	t.Run("InputRootIgnored", func(t *testing.T) {
		otherAction := proto.Clone(action).(*remoteexecution.Action)
		otherAction.InputRootDigest.Hash = "8888888888888888888888888888888888888888888888888888888888888888"
		otherWeakKey, err := builder.GetInputRootAccessWeakKey(digestFunction, otherAction, "v2")
		require.NoError(t, err)
		require.Equal(t, weakKey, otherWeakKey)
	})

	t.Run("Distinct", func(t *testing.T) {
		// Changing the command, the platform, the instance
		// name or the recorder version yields another weak key.
		otherCommand := proto.Clone(action).(*remoteexecution.Action)
		otherCommand.CommandDigest.SizeBytes = 143
		otherPlatform := proto.Clone(action).(*remoteexecution.Action)
		otherPlatform.Platform.Properties[0].Value = "windows"
		for name, weakKeyOf := range map[string]func() (digest.Digest, error){
			"Command": func() (digest.Digest, error) {
				return builder.GetInputRootAccessWeakKey(digestFunction, otherCommand, "v2")
			},
			"Platform": func() (digest.Digest, error) {
				return builder.GetInputRootAccessWeakKey(digestFunction, otherPlatform, "v2")
			},
			"InstanceName": func() (digest.Digest, error) {
				return builder.GetInputRootAccessWeakKey(digest.MustNewFunction("frontseat/p", remoteexecution.DigestFunction_SHA256), action, "v2")
			},
			"RecorderVersion": func() (digest.Digest, error) {
				return builder.GetInputRootAccessWeakKey(digestFunction, action, "v3")
			},
		} {
			otherWeakKey, err := weakKeyOf()
			require.NoError(t, err, name)
			require.NotEqual(t, weakKey.GetHashString(), otherWeakKey.GetHashString(), name)
		}
	})
}

func TestSaltedActionsRequireExactKeys(t *testing.T) {
	f := digest.MustNewFunction("frontseat/b", remoteexecution.DigestFunction_SHA256)
	action := &remoteexecution.Action{CommandDigest: f.NewGenerator(0).Sum().GetProto()}
	_, err := builder.GetInputRootAccessWeakKey(f, action, "v2")
	require.NoError(t, err)
	action.Salt = []byte("frontseat/local/linux/arm64")
	_, err = builder.GetInputRootAccessWeakKey(f, action, "v2")
	require.Error(t, err)
}
