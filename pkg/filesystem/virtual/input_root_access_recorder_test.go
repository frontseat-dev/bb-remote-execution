package virtual_test

import (
	"context"
	"sort"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/emptypb"

	"go.uber.org/mock/gomock"
)

// inputRootAccessRecorderTestFetcher is an InitialContentsFetcher that
// yields a fixed set of children.
type inputRootAccessRecorderTestFetcher map[path.Component]virtual.InitialChild

func (f inputRootAccessRecorderTestFetcher) FetchContents(fileReadMonitorFactory virtual.FileReadMonitorFactory) (map[path.Component]virtual.InitialChild, error) {
	return f, nil
}

func (inputRootAccessRecorderTestFetcher) VirtualApply(data any) bool {
	return false
}

// inputRootAccessRecorderTestReporter is a DirectoryEntryReporter that
// accepts all entries.
type inputRootAccessRecorderTestReporter struct{}

func (inputRootAccessRecorderTestReporter) ReportEntry(nextCookie uint64, name path.Component, child virtual.DirectoryChild, attributes *virtual.Attributes) bool {
	return true
}

var (
	inputRootAccessRecorderTestHello  = digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03", 6)
	inputRootAccessRecorderTestOther  = digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "7e4fa2eb8c7ac089739d5defc4489fad68a100d92082ca35c6b40a4524821f87", 6)
	inputRootAccessRecorderTestScript = digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
)

// newInputRootAccessRecorderTestRoot creates an input root, as
// bb_worker would populate it, with accesses to it being recorded. It
// contains:
//
//	a.txt          "hello\n"
//	b.txt          "hello\n"
//	c.txt          "other\n"
//	tool           executable
//	d/c.txt        "other\n"
//	d/sub/x        "hello\n"
//	e/             empty
//	lf ->          d/c.txt
func newInputRootAccessRecorderTestRoot(ctx context.Context, t *testing.T) (virtual.PrepopulatedDirectory, *virtual.InputRootAccessRecorder) {
	return recorderRoot(ctx, t, false)
}
func recorderRoot(ctx context.Context, t *testing.T, private bool) (virtual.PrepopulatedDirectory, *virtual.InputRootAccessRecorder) {
	ctrl := gomock.NewController(t)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	handleAllocator := virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
	symlinkFactory := virtual.NewHandleAllocatingSymlinkFactory(
		virtual.NewBaseSymlinkFactory(func(requested virtual.AttributesMask, attributes *virtual.Attributes) {}),
		handleAllocator.New(),
		path.UNIXFormat,
	)
	casFileFactory := virtual.NewStatelessHandleAllocatingCASFileFactory(
		virtual.NewBlobAccessCASFileFactory(ctx, cas.ReadInfo{}, errorLogger),
		handleAllocator.New(),
	)
	if private {
		casFileFactory = virtual.NewRecordingCASFileFactory(virtual.NewBlobAccessCASFileFactory(ctx, cas.ReadInfo{}, errorLogger), handleAllocator)
	}
	root := virtual.NewInMemoryPrepopulatedDirectory(
		mock.NewMockFileAllocator(ctrl),
		symlinkFactory,
		errorLogger,
		handleAllocator,
		sort.Sort,
		func(string) bool { return false },
		clock.SystemClock,
		virtual.CaseSensitiveComponentNormalizer,
		func(requested virtual.AttributesMask, attributes *virtual.Attributes) {},
		virtual.NoNamedAttributesFactory,
	)

	file := func(d digest.Digest, isExecutable bool) virtual.InitialChild {
		return virtual.InitialChild{}.FromLeaf(casFileFactory.LookupFile(d, isExecutable, nil))
	}
	link, err := symlinkFactory.LookupSymlink(path.UNIXFormat.NewParser("d/c.txt"))
	require.NoError(t, err)
	require.NoError(t, root.CreateChildren(map[path.Component]virtual.InitialChild{
		path.MustNewComponent("a.txt"): file(inputRootAccessRecorderTestHello, false),
		path.MustNewComponent("b.txt"): file(inputRootAccessRecorderTestHello, false),
		path.MustNewComponent("c.txt"): file(inputRootAccessRecorderTestOther, false),
		path.MustNewComponent("tool"):  file(inputRootAccessRecorderTestScript, true),
		path.MustNewComponent("d"): virtual.InitialChild{}.FromDirectory(inputRootAccessRecorderTestFetcher{
			path.MustNewComponent("c.txt"): file(inputRootAccessRecorderTestOther, false),
			path.MustNewComponent("sub"): virtual.InitialChild{}.FromDirectory(inputRootAccessRecorderTestFetcher{
				path.MustNewComponent("x"): file(inputRootAccessRecorderTestHello, false),
			}),
		}),
		path.MustNewComponent("e"):  virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
		path.MustNewComponent("lf"): virtual.InitialChild{}.FromLeaf(link),
	}, false))

	recorder := virtual.NewInputRootAccessRecorder()
	require.NoError(t, root.RecordInputRootAccesses(recorder))
	return root, recorder
}

func inputRootAccessRecorderTestLookup(ctx context.Context, t *testing.T, d virtual.Directory, name string) virtual.DirectoryChild {
	var out virtual.Attributes
	child, _ := d.VirtualLookup(ctx, path.MustNewComponent(name), virtual.AttributesMaskFileType, &out)
	return child
}

func inputRootAccessRecorderTestEnter(ctx context.Context, t *testing.T, d virtual.Directory, name string) virtual.Directory {
	directory, _ := inputRootAccessRecorderTestLookup(ctx, t, d, name).GetPair()
	require.NotNil(t, directory)
	return directory
}

func inputRootAccessRecorderTestFile(d digest.Digest, isExecutable bool) *inputrootaccess.Lookup_File_ {
	return &inputrootaccess.Lookup_File_{
		File: &inputrootaccess.Lookup_File{
			Digest:       d.GetProto(),
			IsExecutable: isExecutable,
		},
	}
}

var (
	inputRootAccessRecorderTestAbsent    = &inputrootaccess.Lookup_Absent{Absent: &emptypb.Empty{}}
	inputRootAccessRecorderTestDirectory = &inputrootaccess.Lookup_Directory{Directory: &emptypb.Empty{}}
)

func TestInputRootAccessRecorderLookups(t *testing.T) {
	ctx := context.Background()
	root, recorder := newInputRootAccessRecorderTestRoot(ctx, t)

	// A file resolved many times is recorded once, with its digest.
	// Two files of the same contents are each recorded.
	inputRootAccessRecorderTestLookup(ctx, t, root, "a.txt")
	inputRootAccessRecorderTestLookup(ctx, t, root, "a.txt")
	inputRootAccessRecorderTestLookup(ctx, t, root, "b.txt")
	// Whether a file is executable is recorded.
	inputRootAccessRecorderTestLookup(ctx, t, root, "tool")
	// Names that do not exist are recorded as absent, also in
	// directories that have not been initialized before.
	inputRootAccessRecorderTestLookup(ctx, t, root, "missing")
	d := inputRootAccessRecorderTestEnter(ctx, t, root, "d")
	inputRootAccessRecorderTestLookup(ctx, t, d, "c.txt")
	inputRootAccessRecorderTestLookup(ctx, t, d, "missing")
	sub := inputRootAccessRecorderTestEnter(ctx, t, d, "sub")
	inputRootAccessRecorderTestLookup(ctx, t, sub, "x")
	// Symbolic links are recorded with their targets. Following them
	// is up to the caller, which then resolves the target's names.
	inputRootAccessRecorderTestLookup(ctx, t, root, "lf")
	// Names that are opened instead of looked up are recorded as well.
	_, _, _, s := root.VirtualOpenChild(ctx, path.MustNewComponent("opened"), virtual.ShareMaskRead, nil, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusErrNoEnt, s)

	// c.txt, e and the contents of a directory that was resolved
	// but never listed (d) are not recorded.
	testutil.RequireEqualProto(t, &inputrootaccess.Record{
		Lookups: []*inputrootaccess.Lookup{
			{Path: "a.txt", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestHello, false)},
			{Path: "b.txt", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestHello, false)},
			{Path: "d", Result: inputRootAccessRecorderTestDirectory},
			{Path: "d/c.txt", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestOther, false)},
			{Path: "d/missing", Result: inputRootAccessRecorderTestAbsent},
			{Path: "d/sub", Result: inputRootAccessRecorderTestDirectory},
			{Path: "d/sub/x", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestHello, false)},
			{Path: "lf", Result: &inputrootaccess.Lookup_Symlink_{Symlink: &inputrootaccess.Lookup_Symlink{Target: "d/c.txt"}}},
			{Path: "missing", Result: inputRootAccessRecorderTestAbsent},
			{Path: "opened", Result: inputRootAccessRecorderTestAbsent},
			{Path: "tool", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestScript, true)},
		},
		Listings: []*inputrootaccess.Listing{},
	}, recorder.Finish())
}

func TestInputRootAccessRecorderListings(t *testing.T) {
	ctx := context.Background()

	t.Run("ReadDir", func(t *testing.T) {
		// Listing a directory records its entries with their
		// types, but not as resolved: a plain directory listing
		// does not tell what the entries contain. An empty
		// directory is recorded as such.
		root, recorder := newInputRootAccessRecorderTestRoot(ctx, t)
		d := inputRootAccessRecorderTestEnter(ctx, t, root, "d")
		require.Equal(t, virtual.StatusOK, d.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType|virtual.AttributesMaskInodeNumber, inputRootAccessRecorderTestReporter{}))
		require.Equal(t, virtual.StatusOK, d.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType|virtual.AttributesMaskInodeNumber, inputRootAccessRecorderTestReporter{}))
		e := inputRootAccessRecorderTestEnter(ctx, t, root, "e")
		require.Equal(t, virtual.StatusOK, e.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType|virtual.AttributesMaskInodeNumber, inputRootAccessRecorderTestReporter{}))
		require.Equal(t, virtual.StatusOK, root.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType|virtual.AttributesMaskInodeNumber, inputRootAccessRecorderTestReporter{}))

		testutil.RequireEqualProto(t, &inputrootaccess.Record{
			Lookups: []*inputrootaccess.Lookup{
				{Path: "d", Result: inputRootAccessRecorderTestDirectory},
				{Path: "e", Result: inputRootAccessRecorderTestDirectory},
			},
			Listings: []*inputrootaccess.Listing{
				{Path: "", Entries: []*inputrootaccess.Listing_Entry{
					{Name: "a.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "b.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "c.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "d", Type: inputrootaccess.Listing_DIRECTORY},
					{Name: "e", Type: inputrootaccess.Listing_DIRECTORY},
					{Name: "lf", Type: inputrootaccess.Listing_SYMLINK},
					{Name: "tool", Type: inputrootaccess.Listing_FILE},
				}},
				{Path: "d", Entries: []*inputrootaccess.Listing_Entry{
					{Name: "c.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "sub", Type: inputrootaccess.Listing_DIRECTORY},
				}},
				{Path: "e", Entries: []*inputrootaccess.Listing_Entry{}},
			},
		}, recorder.Finish())
	})

	t.Run("ReadDirPlus", func(t *testing.T) {
		// When the attributes of the entries are requested as
		// well, the caller may cache them in place of resolving
		// the entries' names. Every entry is then recorded as
		// resolved.
		root, recorder := newInputRootAccessRecorderTestRoot(ctx, t)
		d := inputRootAccessRecorderTestEnter(ctx, t, root, "d")
		require.Equal(t, virtual.StatusOK, d.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType|virtual.AttributesMaskInodeNumber|virtual.AttributesMaskSizeBytes, inputRootAccessRecorderTestReporter{}))

		testutil.RequireEqualProto(t, &inputrootaccess.Record{
			Lookups: []*inputrootaccess.Lookup{
				{Path: "d", Result: inputRootAccessRecorderTestDirectory},
				{Path: "d/c.txt", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestOther, false)},
				{Path: "d/sub", Result: inputRootAccessRecorderTestDirectory},
			},
			Listings: []*inputrootaccess.Listing{
				{Path: "d", Entries: []*inputrootaccess.Listing_Entry{
					{Name: "c.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "sub", Type: inputrootaccess.Listing_DIRECTORY},
				}},
			},
		}, recorder.Finish())
	})

	t.Run("RemoveDirectory", func(t *testing.T) {
		// Removing a directory tells whether it was empty,
		// which is recorded as a listing.
		root, recorder := newInputRootAccessRecorderTestRoot(ctx, t)
		_, s := root.VirtualRemove(ctx, path.MustNewComponent("d"), true, false)
		require.Equal(t, virtual.StatusErrNotEmpty, s)
		_, s = root.VirtualRemove(ctx, path.MustNewComponent("e"), true, false)
		require.Equal(t, virtual.StatusOK, s)

		testutil.RequireEqualProto(t, &inputrootaccess.Record{
			Lookups: []*inputrootaccess.Lookup{
				{Path: "d", Result: inputRootAccessRecorderTestDirectory},
				{Path: "e", Result: inputRootAccessRecorderTestDirectory},
			},
			Listings: []*inputrootaccess.Listing{
				{Path: "d", Entries: []*inputrootaccess.Listing_Entry{
					{Name: "c.txt", Type: inputrootaccess.Listing_FILE},
					{Name: "sub", Type: inputrootaccess.Listing_DIRECTORY},
				}},
				{Path: "e", Entries: []*inputrootaccess.Listing_Entry{}},
			},
		}, recorder.Finish())
	})
}

func TestInputRootAccessRecorderChangesByAction(t *testing.T) {
	ctx := context.Background()
	root, recorder := newInputRootAccessRecorderTestRoot(ctx, t)

	// A directory that the action creates is recorded as absent at
	// the time of its creation. Neither it nor its contents are
	// recorded afterwards, as they are not part of the input root.
	var out virtual.Attributes
	newDirectory, _, s := root.VirtualMkdir(ctx, path.MustNewComponent("newdir"), &virtual.Attributes{}, virtual.AttributesMaskFileType, &out)
	require.Equal(t, virtual.StatusOK, s)
	inputRootAccessRecorderTestLookup(ctx, t, root, "newdir")
	_, _, s = newDirectory.VirtualMkdir(ctx, path.MustNewComponent("inner"), &virtual.Attributes{}, virtual.AttributesMaskFileType, &out)
	require.Equal(t, virtual.StatusOK, s)
	inputRootAccessRecorderTestLookup(ctx, t, newDirectory, "inner")
	require.Equal(t, virtual.StatusOK, newDirectory.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType, inputRootAccessRecorderTestReporter{}))

	// A file of the input root that the action removes is recorded
	// as it was before it was removed. A file the action creates in
	// its place afterwards is not recorded.
	_, s = root.VirtualRemove(ctx, path.MustNewComponent("b.txt"), false, true)
	require.Equal(t, virtual.StatusOK, s)
	_, _, s = root.VirtualMknod(ctx, path.MustNewComponent("b.txt"), (&virtual.Attributes{}).SetFileType(filesystem.FileTypeSymlink).SetSymlinkTarget(path.UNIXFormat.NewParser("a.txt")), virtual.AttributesMaskFileType, &out)
	require.Equal(t, virtual.StatusOK, s)
	inputRootAccessRecorderTestLookup(ctx, t, root, "b.txt")

	// Renaming resolves both names. A name the action already
	// resolved keeps what it first resolved to.
	_, _, s = root.VirtualRename(ctx, path.MustNewComponent("newdir"), root, path.MustNewComponent("renamed"))
	require.Equal(t, virtual.StatusOK, s)
	inputRootAccessRecorderTestLookup(ctx, t, root, "renamed")

	// Accesses after recording finished are not recorded.
	record := recorder.Finish()
	inputRootAccessRecorderTestLookup(ctx, t, root, "c.txt")
	require.Equal(t, virtual.StatusOK, root.VirtualReadDir(ctx, 0, virtual.AttributesMaskFileType, inputRootAccessRecorderTestReporter{}))

	testutil.RequireEqualProto(t, &inputrootaccess.Record{
		Lookups: []*inputrootaccess.Lookup{
			{Path: "b.txt", Result: inputRootAccessRecorderTestFile(inputRootAccessRecorderTestHello, false)},
			{Path: "newdir", Result: inputRootAccessRecorderTestAbsent},
			{Path: "renamed", Result: inputRootAccessRecorderTestAbsent},
		},
		Listings: []*inputrootaccess.Listing{},
	}, record)
	testutil.RequireEqualProto(t, record, recorder.Finish())
}

func TestMetadataLookupDoesNotDependOnContent(t *testing.T) {
	ctx := context.Background()
	root, recorder := recorderRoot(ctx, t, true)
	_, first := inputRootAccessRecorderTestLookup(ctx, t, root, "a.txt").GetPair()
	_, second := inputRootAccessRecorderTestLookup(ctx, t, root, "b.txt").GetPair()
	var a, b virtual.Attributes
	first.VirtualGetAttributes(ctx, virtual.AttributesMaskInodeNumber, &a)
	second.VirtualGetAttributes(ctx, virtual.AttributesMaskInodeNumber, &b)
	require.NotEqual(t, a.GetInodeNumber(), b.GetInodeNumber())
	require.Equal(t, virtual.StatusOK, second.VirtualOpenSelf(ctx, virtual.ShareMaskRead, &virtual.OpenExistingOptions{}, 0, &b))
	second.VirtualClose(virtual.ShareMaskRead)
	record := recorder.Finish()
	require.Len(t, record.Lookups, 2)
	require.True(t, record.Lookups[0].GetFile().GetMetadataOnly())
	require.False(t, record.Lookups[1].GetFile().GetMetadataOnly())
}

func TestInputTransfersRequireContent(t *testing.T) {
	ctx := context.Background()
	for _, op := range []string{"link", "rename", "move directory", "executable"} {
		t.Run(op, func(t *testing.T) {
			root, recorder := recorderRoot(ctx, t, true)
			name := "a.txt"
			if op == "executable" {
				name = "tool"
			}
			_, leaf := inputRootAccessRecorderTestLookup(ctx, t, root, name).GetPair()
			out := path.MustNewComponent("out")
			switch op {
			case "link":
				_, status := root.VirtualLink(ctx, out, leaf, 0, &virtual.Attributes{})
				require.Equal(t, virtual.StatusOK, status)
			case "rename":
				_, _, status := root.VirtualRename(ctx, path.MustNewComponent(name), root, out)
				require.Equal(t, virtual.StatusOK, status)
			case "move directory":
				// d/sub/x has not even been looked up. The entire root must match.
				_, _, status := root.VirtualRename(ctx, path.MustNewComponent("d"), root, out)
				require.Equal(t, virtual.StatusOK, status)
			}
			record := recorder.Finish()
			if op == "move directory" {
				require.True(t, record.ExactOnly)
				return
			}
			require.False(t, record.ExactOnly)
			for _, l := range record.Lookups {
				if l.Path == name {
					require.NotNil(t, l.GetFile())
					require.False(t, l.GetFile().MetadataOnly)
					return
				}
			}
			t.Fatal("lost source file")
		})
	}
}
