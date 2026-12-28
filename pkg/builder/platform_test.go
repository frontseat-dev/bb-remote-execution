package builder_test

import (
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAddPlatformProperty(t *testing.T) {
	platform := &remoteexecution.Platform{
		Properties: []*remoteexecution.Platform_Property{
			{Name: "ISA", Value: "aarch64"},
			{Name: "OSFamily", Value: "linux"},
			{Name: "container-image", Value: "docker://example"},
		},
	}

	t.Run("Sorted", func(t *testing.T) {
		// The property is placed where REv2's ordering
		// requires it, and the original platform is left
		// untouched.
		newPlatform, err := builder.AddPlatformProperty(platform, "observe", "v1")
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "ISA", Value: "aarch64"},
				{Name: "OSFamily", Value: "linux"},
				{Name: "container-image", Value: "docker://example"},
				{Name: "observe", Value: "v1"},
			},
		}, newPlatform)
		require.Len(t, platform.Properties, 3)

		newPlatform, err = builder.AddPlatformProperty(newPlatform, "Root", "/build/action/root")
		require.NoError(t, err)
		require.Equal(t, "Root", newPlatform.Properties[2].Name)
	})

	t.Run("ChangesBesideObserve", func(t *testing.T) {
		// A runner of a build directory that records both its
		// accesses and its changes advertises both, sorted.
		newPlatform, err := builder.AddPlatformProperty(platform, "observe", "v1")
		require.NoError(t, err)
		newPlatform, err = builder.AddPlatformProperty(newPlatform, "changes", "v1")
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "ISA", Value: "aarch64"},
				{Name: "OSFamily", Value: "linux"},
				{Name: "changes", Value: "v1"},
				{Name: "container-image", Value: "docker://example"},
				{Name: "observe", Value: "v1"},
			},
		}, newPlatform)
	})

	t.Run("Empty", func(t *testing.T) {
		newPlatform, err := builder.AddPlatformProperty(nil, "observe", "v1")
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "observe", Value: "v1"},
			},
		}, newPlatform)
	})

	t.Run("Duplicate", func(t *testing.T) {
		// A property that is already configured is not
		// overridden.
		_, err := builder.AddPlatformProperty(platform, "OSFamily", "windows")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Platform already contains a property named \"OSFamily\""), err)
	})

	t.Run("NoName", func(t *testing.T) {
		_, err := builder.AddPlatformProperty(platform, "", "v1")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Platform property name is empty"), err)
	})
}
