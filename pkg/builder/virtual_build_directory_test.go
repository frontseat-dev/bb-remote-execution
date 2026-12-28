package builder_test

import (
	"context"
	"io"
	"os"
	"sort"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	runnerpb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.uber.org/mock/gomock"
)

// The files of an input root can be written by the action where the
// build directory is told so. A file that is written is uploaded with
// the contents the action gave it, while its sibling with the same
// digest remains the object in the Content Addressable Storage.
// Otherwise, files of the input root are immutable.
func TestVirtualBuildDirectoryInputRootFilesWritable(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	uploader := mock.NewMockBlobUploader(ctrl)
	reader := mock.NewMockReader[[]byte](ctrl)
	params := mock.NewMockCDCParametersFetcher(ctrl)
	params.EXPECT().FetchCDCParameters(gomock.Any(), gomock.Any()).Return(&remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 1 << 20, HorizonSizeBytes: 64}, nil).AnyTimes()
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
	defaultAttributesSetter := func(requested virtual.AttributesMask, attributes *virtual.Attributes) {}
	symlinkFactory := virtual.NewHandleAllocatingSymlinkFactory(
		virtual.NewBaseSymlinkFactory(defaultAttributesSetter),
		handleAllocator.New(),
		path.UNIXFormat,
	)
	newBuildDirectory := func() (virtual.PrepopulatedDirectory, builder.BuildDirectory) {
		directory := virtual.NewInMemoryPrepopulatedDirectory(
			mock.NewMockFileAllocator(ctrl),
			symlinkFactory,
			errorLogger,
			handleAllocator,
			sort.Sort,
			func(string) bool { return false },
			clock.SystemClock,
			virtual.CaseSensitiveComponentNormalizer,
			defaultAttributesSetter,
			virtual.NoNamedAttributesFactory,
		)
		return directory, builder.NewVirtualBuildDirectory(
			directory,
			directoryFetcher,
			cas.ReadInfo{ChunkBytesReader: reader, CDCParametersFetcher: params}, uploader,
			symlinkFactory,
			mock.NewMockCharacterDeviceFactory(ctrl),
			handleAllocator,
			defaultAttributesSetter,
			clock.SystemClock,
		)
	}

	digestFunction := digest.MustNewFunction("example", remoteexecution.DigestFunction_SHA256)
	digestOf := func(contents string) digest.Digest {
		generator := digestFunction.NewGenerator(int64(len(contents)))
		generator.Write([]byte(contents))
		return generator.Sum()
	}
	fileDigest := digestOf("Hello")
	inputRootDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", 123)
	directoryFetcher.EXPECT().GetDirectory(gomock.Any(), inputRootDigest).Return(&remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{
			{Name: "a", Digest: fileDigest.GetProto()},
			{Name: "b", Digest: fileDigest.GetProto()},
		},
	}, nil).AnyTimes()
	reader.EXPECT().Read(gomock.Any(), fileDigest).Return([]byte("Hello"), nil).AnyTimes()
	lookup := func(d virtual.PrepopulatedDirectory, name string) virtual.LinkableLeaf {
		child, err := d.LookupChild(path.MustNewComponent(name))
		require.NoError(t, err)
		_, leaf := child.GetPair()
		require.NotNil(t, leaf)
		return leaf
	}

	for _, tc := range []struct {
		name    string
		exit    int64
		uploads int
		value   string
	}{{"MoveUnreadSubtree", 0, 4, "one"}, {"MoveEditedSubtree", 0, 4, "two"}, {"FailedCommand", 23, 2, "three"}} {
		t.Run(tc.name, func(t *testing.T) {
			// Rename an entire directory without opening its children.
			// The changes depend on bytes absent from the access record.
			inputRootDigest := digestOf("root:" + tc.value)
			subtree := digestOf("subtree:" + tc.value)
			directoryFetcher.EXPECT().GetDirectory(gomock.Any(), inputRootDigest).Return(&remoteexecution.Directory{
				Directories: []*remoteexecution.DirectoryNode{{Name: "src", Digest: subtree.GetProto()}},
			}, nil)
			if tc.exit == 0 {
				directoryFetcher.EXPECT().GetDirectory(gomock.Any(), subtree).Return(&remoteexecution.Directory{
					Files: []*remoteexecution.FileNode{{Name: "file", Digest: digestOf(tc.value).GetProto()}},
				}, nil)
			}
			directory, base := newBuildDirectory()
			creator := builder.NewFixedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(base), path.MustNewComponent("action"))
			command := mock.NewMockReader[*remoteexecution.Command](ctrl)
			command.EXPECT().Read(gomock.Any(), digestOf("cmd")).Return(&remoteexecution.Command{Arguments: []string{"mv", "src", "dst"}}, nil)
			runner := mock.NewMockRunnerClient(ctrl)
			runner.EXPECT().Run(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *runnerpb.RunRequest, _ ...grpc.CallOption) (*runnerpb.RunResponse, error) {
				require.Equal(t, "action/root", request.InputRootDirectory)
				child, err := directory.LookupChild(path.MustNewComponent("action"))
				require.NoError(t, err)
				action, _ := child.GetPair()
				for _, name := range []string{"stdout", "stderr"} {
					file, _, _, s := action.VirtualOpenChild(ctx, path.MustNewComponent(name), virtual.ShareMaskWrite, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsWrite), nil, 0, &virtual.Attributes{})
					require.Equal(t, virtual.StatusOK, s)
					file.VirtualClose(virtual.ShareMaskWrite)
				}
				child, err = action.LookupChild(path.MustNewComponent("root"))
				require.NoError(t, err)
				root, _ := child.GetPair()
				_, _, s := root.VirtualRename(ctx, path.MustNewComponent("src"), root, path.MustNewComponent("dst"))
				require.Equal(t, virtual.StatusOK, s)
				return &runnerpb.RunResponse{ExitCode: tc.exit}, nil
			})
			blobs := map[string][]byte{}
			uploader.EXPECT().UploadBlob(gomock.Any(), digestFunction, gomock.Any()).DoAndReturn(func(_ context.Context, _ digest.Function, b filesystem.FileReader) (digest.Digest, error) {
				defer b.Close()
				size, err := b.Len()
				require.NoError(t, err)
				data, err := io.ReadAll(io.NewSectionReader(b, 0, size))
				require.NoError(t, err)
				d := digestOf(string(data))
				blobs[d.GetHashString()] = data
				return d, nil
			}).Times(tc.uploads)
			executor := builder.NewLocalBuildExecutor(command, uploader, creator, runner, clock.SystemClock, time.Second, nil, nil, false, builder.WithInputRootChanges())
			response := executor.Execute(ctx, pool.NewBlockDeviceBackedFilePool(mock.NewMockBlockDevice(ctrl), pool.NewBitmapSectorAllocator(16), 16), nil, digestFunction, &remoteworker.DesiredState_Executing{
				ActionDigest: digestOf("exec:" + tc.value).GetProto(),
				Action:       &remoteexecution.Action{CommandDigest: digestOf("cmd").GetProto(), InputRootDigest: inputRootDigest.GetProto(), Timeout: durationpb.New(time.Minute)},
			}, make(chan *remoteworker.CurrentState_Executing, 10))
			require.Nil(t, response.Status)
			meta := response.Result.ExecutionMetadata.AuxiliaryMetadata
			require.EqualValues(t, tc.exit, response.Result.ExitCode)
			if tc.exit != 0 {
				require.Empty(t, meta)
				return
			}
			require.Len(t, meta, 2)
			var changes inputrootaccess.ChangesReference
			var record inputrootaccess.RecordReference
			require.NoError(t, meta[0].UnmarshalTo(&changes))
			require.NoError(t, meta[1].UnmarshalTo(&record))
			require.Contains(t, blobs, record.RecordDigest.Hash)
			require.Nil(t, record.WeakKeyDigest)
			var result inputrootaccess.Changes
			require.NoError(t, proto.Unmarshal(blobs[changes.ChangesDigest.Hash], &result))
			require.Len(t, result.Changes, 2)
			require.Equal(t, "dst/file", result.Changes[0].Path)
			require.True(t, proto.Equal(digestOf(tc.value).GetProto(), result.Changes[0].GetWritten().Digest))
			require.Equal(t, "src", result.Changes[1].Path)
			require.NotNil(t, result.Changes[1].GetRemoved())
			_, err := directory.LookupChild(path.MustNewComponent("action"))
			require.ErrorIs(t, err, os.ErrNotExist)
		})

	}
	t.Run("Writable", func(t *testing.T) {
		directory, buildDirectory := newBuildDirectory()
		buildDirectory.InstallHooks(
			pool.NewBlockDeviceBackedFilePool(mock.NewMockBlockDevice(ctrl), pool.NewBitmapSectorAllocator(16), 16),
			errorLogger,
		)
		// As bb_worker does: the input root is a directory
		// inside the build directory the hooks are installed on.
		require.NoError(t, buildDirectory.Mkdir(path.MustNewComponent("root"), 0o777))
		inputRootDirectory, err := buildDirectory.EnterBuildDirectory(path.MustNewComponent("root"))
		require.NoError(t, err)
		require.NoError(t, inputRootDirectory.(interface{ MakeInputRootWritable() error }).MakeInputRootWritable())
		require.NoError(t, inputRootDirectory.MergeDirectoryContents(ctx, errorLogger, inputRootDigest, nil))

		child, err := directory.LookupChild(path.MustNewComponent("root"))
		require.NoError(t, err)
		inputRoot, _ := child.GetPair()
		require.NotNil(t, inputRoot)
		a := lookup(inputRoot, "a")
		require.Equal(t, virtual.StatusOK, a.VirtualOpenSelf(ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{Truncate: true}, 0, &virtual.Attributes{}))
		a.VirtualClose(virtual.ShareMaskWrite)

		uploader.EXPECT().UploadBlob(gomock.Any(), digestFunction, gomock.Any()).DoAndReturn(func(_ context.Context, _ digest.Function, b filesystem.FileReader) (digest.Digest, error) {
			defer b.Close()
			n, err := b.Len()
			require.NoError(t, err)
			require.Zero(t, n)
			return digestOf(""), nil
		})
		uploadedDigest, err := inputRootDirectory.UploadFile(ctx, path.MustNewComponent("a"), digestFunction, nil)
		require.NoError(t, err)
		require.Equal(t, digestOf(""), uploadedDigest)

		uploadedDigest, err = inputRootDirectory.UploadFile(ctx, path.MustNewComponent("b"), digestFunction, nil)
		require.NoError(t, err)
		require.Equal(t, fileDigest, uploadedDigest)
	})

	t.Run("Immutable", func(t *testing.T) {
		// Without the option, files of the input root remain
		// immutable, even though the action's files are
		// allocated from a file pool.
		directory, buildDirectory := newBuildDirectory()
		buildDirectory.InstallHooks(
			pool.NewBlockDeviceBackedFilePool(mock.NewMockBlockDevice(ctrl), pool.NewBitmapSectorAllocator(16), 16),
			errorLogger,
		)
		require.NoError(t, buildDirectory.Mkdir(path.MustNewComponent("root"), 0o777))
		inputRootDirectory, err := buildDirectory.EnterBuildDirectory(path.MustNewComponent("root"))
		require.NoError(t, err)
		require.NoError(t, inputRootDirectory.MergeDirectoryContents(ctx, errorLogger, inputRootDigest, nil))
		child, err := directory.LookupChild(path.MustNewComponent("root"))
		require.NoError(t, err)
		inputRoot, _ := child.GetPair()
		require.NotNil(t, inputRoot)
		a := lookup(inputRoot, "a")
		require.Equal(t, virtual.StatusErrAccess, a.VirtualOpenSelf(ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}))
	})

	t.Run("WritableWithoutHooks", func(t *testing.T) {
		// Files can only be made writable if there is a file
		// pool to allocate them from.
		_, inputRootDirectory := newBuildDirectory()
		require.Error(t, inputRootDirectory.(interface{ MakeInputRootWritable() error }).MakeInputRootWritable())
	})
}
