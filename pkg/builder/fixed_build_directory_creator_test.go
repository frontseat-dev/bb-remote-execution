package builder_test

import (
	"context"
	"os"
	"syscall"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestFixedBuildDirectoryCreator(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	baseBuildDirectoryCreator := mock.NewMockBuildDirectoryCreator(ctrl)
	buildDirectoryCreator := builder.NewFixedBuildDirectoryCreator(baseBuildDirectoryCreator, path.MustNewComponent("action"))
	baseBuildDirectoryPath := (*path.Trace)(nil).Append(path.MustNewComponent("build"))
	actionDigest := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)

	t.Run("Success", func(t *testing.T) {
		// Every action, whether it may run in parallel or not,
		// gets the same subdirectory, which is removed when the
		// action completes.
		for _, d := range []*digest.Digest{&actionDigest, nil} {
			baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
			baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, d).Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
			baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("action"), os.FileMode(0o777))
			subDirectory := mock.NewMockBuildDirectory(ctrl)
			baseBuildDirectory.EXPECT().EnterBuildDirectory(path.MustNewComponent("action")).Return(subDirectory, nil)

			buildDirectory, buildDirectoryPath, err := buildDirectoryCreator.GetBuildDirectory(ctx, d)
			require.NoError(t, err)
			require.Equal(t, baseBuildDirectoryPath.Append(path.MustNewComponent("action")), buildDirectoryPath)

			subDirectory.EXPECT().Close()
			baseBuildDirectory.EXPECT().RemoveAll(path.MustNewComponent("action"))
			baseBuildDirectory.EXPECT().Close()
			require.NoError(t, buildDirectory.Close())
		}
	})

	t.Run("InUse", func(t *testing.T) {
		// If the subdirectory already exists, the action is
		// not run in it.
		baseBuildDirectory := mock.NewMockBuildDirectory(ctrl)
		baseBuildDirectoryCreator.EXPECT().GetBuildDirectory(ctx, &actionDigest).Return(baseBuildDirectory, baseBuildDirectoryPath, nil)
		baseBuildDirectory.EXPECT().Mkdir(path.MustNewComponent("action"), os.FileMode(0o777)).Return(syscall.EEXIST)
		baseBuildDirectory.EXPECT().Close()

		_, _, err := buildDirectoryCreator.GetBuildDirectory(ctx, &actionDigest)
		require.Equal(t, codes.Internal, status.Code(err))
		require.Equal(t, "Failed to create build directory \"build/action\": file exists", status.Convert(err).Message())
	})
}
