package virtual_test

import (
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// inputRootChangesTestDirectory is the initial contents of a directory
// of an input root, which are loaded when the directory is first
// accessed. Loading the contents of a directory that may not be
// loaded fails the test.
type inputRootChangesTestDirectory struct {
	t        *testing.T
	mayLoad  bool
	children map[string]virtual.InitialChild
}

func (d *inputRootChangesTestDirectory) VirtualApply(data any) bool {
	return false
}

func (d *inputRootChangesTestDirectory) FetchContents(fileReadMonitorFactory virtual.FileReadMonitorFactory) (map[path.Component]virtual.InitialChild, error) {
	if !d.mayLoad {
		d.t.Error("Contents of a directory were loaded, while they may not be")
	}
	children := make(map[path.Component]virtual.InitialChild, len(d.children))
	for name, child := range d.children {
		children[path.MustNewComponent(name)] = child
	}
	return children, nil
}

// inputRootChangesTest is an input root whose files can be written, as
// bb_worker provides it to an action whose changes are recorded.
type inputRootChangesTest struct {
	*copyOnWriteTest
	t          *testing.T
	blobDigest digest.Digest
	root       virtual.PrepopulatedDirectory
	recorder   *virtual.InputRootChangesRecorder
}

func newInputRootChangesTest(t *testing.T, files []string, directories func(e *inputRootChangesTest) map[string]virtual.InitialChild) *inputRootChangesTest {
	e := &inputRootChangesTest{
		copyOnWriteTest: newCopyOnWriteTest(t, 100, 100000),
		t:               t,
	}
	e.blobDigest = e.provide(copyOnWriteTestContents)
	leaves := map[string]virtual.LinkableLeaf{}
	for _, name := range files {
		leaves[name] = e.file()
	}
	e.root = e.newRoot(t, leaves)
	if directories != nil {
		children := map[path.Component]virtual.InitialChild{}
		for name, child := range directories(e) {
			children[path.MustNewComponent(name)] = child
		}
		require.NoError(t, e.root.CreateChildren(children, false))
	}

	// Every file that is uploaded must be stored with the contents
	// its digest names.
	e.uploader.EXPECT().UploadBlob(gomock.Any(), e.digestFunction, gomock.Any()).DoAndReturn(e.checkUpload(t, nil)).AnyTimes()
	e.recorder = virtual.NewInputRootChangesRecorder()
	require.NoError(t, e.root.RecordInputRootChanges(e.recorder))
	return e
}

// file returns a file of the input root.
func (e *inputRootChangesTest) file() virtual.LinkableLeaf {
	return e.casFileFactory.LookupFile(e.blobDigest, false, nil)
}

// directory returns a directory of the input root that holds files.
func (e *inputRootChangesTest) directory(files []string, mayLoad bool) virtual.InitialChild {
	children := map[string]virtual.InitialChild{}
	for _, name := range files {
		children[name] = virtual.InitialChild{}.FromLeaf(e.file())
	}
	return e.directoryOf(children, mayLoad)
}

func (e *inputRootChangesTest) directoryOf(children map[string]virtual.InitialChild, mayLoad bool) virtual.InitialChild {
	return virtual.InitialChild{}.FromDirectory(&inputRootChangesTestDirectory{t: e.t, mayLoad: mayLoad, children: children})
}

func (e *inputRootChangesTest) enter(t *testing.T, names ...string) virtual.Directory {
	var d virtual.Directory = e.root
	for _, name := range names {
		d = inputRootAccessRecorderTestEnter(e.ctx, t, d, name)
	}
	return d
}

func (e *inputRootChangesTest) lookup(t *testing.T, d virtual.Directory, name string) virtual.Leaf {
	_, leaf := inputRootAccessRecorderTestLookup(e.ctx, t, d, name).GetPair()
	require.NotNil(t, leaf)
	return leaf
}

// create a file holding the provided contents, as open(O_CREAT) and
// write() do.
func (e *inputRootChangesTest) create(t *testing.T, d virtual.Directory, name, contents string) {
	leaf, _, _, s := d.VirtualOpenChild(e.ctx, path.MustNewComponent(name), virtual.ShareMaskWrite, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite), nil, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	e.write(t, leaf, contents, 0)
	leaf.VirtualClose(virtual.ShareMaskWrite)
}

// overwrite a file with the provided contents, as open(O_TRUNC) and
// write() do.
func (e *inputRootChangesTest) overwrite(t *testing.T, d virtual.Directory, name, contents string) {
	leaf := e.lookup(t, d, name)
	e.open(t, leaf, virtual.ShareMaskWrite, true)
	e.write(t, leaf, contents, 0)
	leaf.VirtualClose(virtual.ShareMaskWrite)
}

func (e *inputRootChangesTest) chmod(t *testing.T, d virtual.Directory, name string, permissions virtual.Permissions) {
	leaf := e.lookup(t, d, name)
	require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetPermissions(permissions), 0, &virtual.Attributes{}))
}

func (e *inputRootChangesTest) remove(t *testing.T, d virtual.Directory, name string) {
	_, s := d.VirtualRemove(e.ctx, path.MustNewComponent(name), true, true)
	require.Equal(t, virtual.StatusOK, s)
}

func (e *inputRootChangesTest) rename(t *testing.T, oldDirectory virtual.Directory, oldName string, newDirectory virtual.Directory, newName string) {
	_, _, s := oldDirectory.VirtualRename(e.ctx, path.MustNewComponent(oldName), newDirectory, path.MustNewComponent(newName))
	require.Equal(t, virtual.StatusOK, s)
}

func (e *inputRootChangesTest) mkdir(t *testing.T, d virtual.Directory, name string) virtual.Directory {
	directory, _, s := d.VirtualMkdir(e.ctx, path.MustNewComponent(name), &virtual.Attributes{}, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	return directory
}

func (e *inputRootChangesTest) symlink(t *testing.T, d virtual.Directory, name, target string) {
	var createAttributes virtual.Attributes
	createAttributes.SetFileType(filesystem.FileTypeSymlink)
	createAttributes.SetSymlinkTarget(path.UNIXFormat.NewParser(target))
	_, _, s := d.VirtualMknod(e.ctx, path.MustNewComponent(name), &createAttributes, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
}

func (e *inputRootChangesTest) finish(t *testing.T) *inputrootaccess.Changes {
	changes, err := e.recorder.Finish(e.ctx, e.uploader, e.digestFunction, nil)
	require.NoError(t, err)
	return changes
}

func (e *inputRootChangesTest) written(p, contents string, isExecutable bool) *inputrootaccess.Change {
	return &inputrootaccess.Change{
		Path: p,
		Change: &inputrootaccess.Change_Written_{
			Written: &inputrootaccess.Change_Written{
				Digest:       e.digestOf(contents).GetProto(),
				IsExecutable: isExecutable,
			},
		},
	}
}

func inputRootChangesTestRemoved(p string) *inputrootaccess.Change {
	return &inputrootaccess.Change{
		Path:   p,
		Change: &inputrootaccess.Change_Removed{Removed: &emptypb.Empty{}},
	}
}

func inputRootChangesTestSymlink(p, target string) *inputrootaccess.Change {
	return &inputrootaccess.Change{
		Path: p,
		Change: &inputrootaccess.Change_Symlink_{
			Symlink: &inputrootaccess.Change_Symlink{Target: target},
		},
	}
}

func TestInputRootChangesRecorderNothingChanged(t *testing.T) {
	// Files that are read, looked up or listed, and directories
	// that are entered, are no changes. A directory whose contents
	// are never loaded is not visited.
	e := newInputRootChangesTest(t, []string{"read", "untouched"}, func(e *inputRootChangesTest) map[string]virtual.InitialChild {
		return map[string]virtual.InitialChild{
			"loaded":   e.directory([]string{"file"}, true),
			"unloaded": e.directory([]string{"file"}, false),
		}
	})
	require.Equal(t, copyOnWriteTestContents, e.read(t, e.lookup(t, e.root, "read")))
	e.lookup(t, e.enter(t, "loaded"), "file")
	inputRootAccessRecorderTestLookup(e.ctx, t, e.root, "unloaded")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{}, e.finish(t))
}

func TestInputRootChangesRecorderWrittenFiles(t *testing.T) {
	e := newInputRootChangesTest(t, []string{"blind", "different", "opened", "tool", "untouched"}, nil)

	// A file that is written with the contents it already had is
	// a change all the same.
	e.overwrite(t, e.root, "blind", copyOnWriteTestContents)
	e.overwrite(t, e.root, "different", "Something else")
	// Opening a file for writing may have truncated it.
	leaf := e.lookup(t, e.root, "opened")
	e.open(t, leaf, virtual.ShareMaskWrite, false)
	leaf.VirtualClose(virtual.ShareMaskWrite)
	// Making a file executable is a change of its own, without
	// the file being written.
	e.chmod(t, e.root, "tool", virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute)

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			e.written("blind", copyOnWriteTestContents, false),
			e.written("different", "Something else", false),
			e.written("opened", copyOnWriteTestContents, false),
			e.written("tool", copyOnWriteTestContents, true),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderCreatedAndRemoved(t *testing.T) {
	e := newInputRootChangesTest(t, []string{"removed", "replaced-by-link"}, func(e *inputRootChangesTest) map[string]virtual.InitialChild {
		return map[string]virtual.InitialChild{
			"rmrf":     e.directory([]string{"a", "b"}, true),
			"unloaded": e.directory([]string{"a"}, false),
		}
	})

	e.create(t, e.root, "created", "New file")
	e.remove(t, e.root, "removed")
	e.remove(t, e.root, "replaced-by-link")
	e.symlink(t, e.root, "replaced-by-link", "../target")
	e.symlink(t, e.root, "link", "created")

	// A directory that is removed with everything in it, and made
	// again with something else in it, is removed, after which its
	// new contents are changes of their own.
	rmrf := e.enter(t, "rmrf")
	e.remove(t, rmrf, "a")
	e.remove(t, rmrf, "b")
	e.remove(t, e.root, "rmrf")
	e.create(t, e.mkdir(t, e.root, "rmrf"), "c", "Recreated")

	// A new directory holding nothing is no change. One that holds
	// files is a change by the files it holds.
	e.mkdir(t, e.root, "empty")
	e.create(t, e.mkdir(t, e.mkdir(t, e.root, "new"), "nested"), "file", "Nested")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			e.written("created", "New file", false),
			inputRootChangesTestSymlink("link", "created"),
			e.written("new/nested/file", "Nested", false),
			inputRootChangesTestRemoved("removed"),
			inputRootChangesTestSymlink("replaced-by-link", "../target"),
			inputRootChangesTestRemoved("rmrf"),
			e.written("rmrf/c", "Recreated", false),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderRenamed(t *testing.T) {
	e := newInputRootChangesTest(t, []string{"and-back", "file", "over", "under"}, func(e *inputRootChangesTest) map[string]virtual.InitialChild {
		return map[string]virtual.InitialChild{
			// Moved before its contents were ever loaded,
			// so that they are loaded to compute the
			// changes.
			"moved": e.directoryOf(map[string]virtual.InitialChild{
				"a":   virtual.InitialChild{}.FromLeaf(e.file()),
				"sub": e.directory([]string{"b"}, true),
			}, true),
			// Removed: its contents are loaded, as it must
			// be empty.
			"replaced": e.directory(nil, true),
		}
	})

	// A file that is renamed and renamed back is no change.
	e.rename(t, e.root, "and-back", e.root, "elsewhere")
	e.rename(t, e.root, "elsewhere", e.root, "and-back")

	// A file of the input root that is renamed is written at its
	// new path, with the contents it had, and removed at its old
	// one.
	e.rename(t, e.root, "file", e.root, "renamed")
	// A file renamed over another replaces it.
	e.rename(t, e.root, "over", e.root, "under")

	// A directory that is renamed is removed, and all of its files
	// are written at its new path.
	e.rename(t, e.root, "moved", e.root, "moved-to")

	// A directory of the input root that is replaced by another is
	// removed, after which the other's contents are changes.
	e.remove(t, e.root, "replaced")
	e.create(t, e.mkdir(t, e.root, "replaced"), "d", "Replacement")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			inputRootChangesTestRemoved("file"),
			inputRootChangesTestRemoved("moved"),
			e.written("moved-to/a", copyOnWriteTestContents, false),
			e.written("moved-to/sub/b", copyOnWriteTestContents, false),
			inputRootChangesTestRemoved("over"),
			e.written("renamed", copyOnWriteTestContents, false),
			inputRootChangesTestRemoved("replaced"),
			e.written("replaced/d", "Replacement", false),
			e.written("under", copyOnWriteTestContents, false),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderRenamedDirectoryIntoNewDirectory(t *testing.T) {
	// A directory of the input root that ends up at its original
	// path, beneath a directory that replaced its parent, is
	// reported whole, as everything beneath its parent's path was
	// removed.
	e := newInputRootChangesTest(t, nil, func(e *inputRootChangesTest) map[string]virtual.InitialChild {
		return map[string]virtual.InitialChild{
			"x": e.directoryOf(map[string]virtual.InitialChild{
				"y": e.directory([]string{"file"}, true),
			}, true),
		}
	})
	e.rename(t, e.root, "x", e.root, "x2")
	x := e.mkdir(t, e.root, "x")
	e.rename(t, e.enter(t, "x2"), "y", x, "y")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			inputRootChangesTestRemoved("x"),
			e.written("x/y/file", copyOnWriteTestContents, false),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderHardLink(t *testing.T) {
	// A file linked to a new name is written there. Writing it
	// through that name changes the file of the input root too.
	e := newInputRootChangesTest(t, []string{"linked", "written-through-link"}, nil)
	_, s := e.root.VirtualLink(e.ctx, path.MustNewComponent("link"), e.lookup(t, e.root, "linked"), 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	_, s = e.root.VirtualLink(e.ctx, path.MustNewComponent("other-link"), e.lookup(t, e.root, "written-through-link"), 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	e.overwrite(t, e.root, "other-link", "Through the link")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			e.written("link", copyOnWriteTestContents, false),
			e.written("other-link", "Through the link", false),
			e.written("written-through-link", "Through the link", false),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderWorkerCreatedBeforeStart(t *testing.T) {
	// What the worker creates before recording starts (parent
	// directories of outputs) is part of the input root.
	e := &inputRootChangesTest{copyOnWriteTest: newCopyOnWriteTest(t, 100, 100000), t: t}
	e.blobDigest = e.provide(copyOnWriteTestContents)
	e.root = e.newRoot(t, nil)
	out, err := e.root.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("out"))
	require.NoError(t, err)
	_, err = out.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("bin"))
	require.NoError(t, err)
	want := "Output"
	e.uploader.EXPECT().UploadBlob(gomock.Any(), e.digestFunction, gomock.Any()).DoAndReturn(e.checkUpload(t, &want))
	e.recorder = virtual.NewInputRootChangesRecorder()
	require.NoError(t, e.root.RecordInputRootChanges(e.recorder))
	require.Error(t, e.root.RecordInputRootChanges(virtual.NewInputRootChangesRecorder()))

	// Outputs are reported as any other change.
	e.create(t, e.enter(t, "out", "bin"), "output", "Output")

	testutil.RequireEqualProto(t, &inputrootaccess.Changes{
		Changes: []*inputrootaccess.Change{
			e.written("out/bin/output", "Output", false),
		},
	}, e.finish(t))
}

func TestInputRootChangesRecorderOtherFileTypes(t *testing.T) {
	// Changes cannot describe files other than regular files and
	// symbolic links.
	e := newInputRootChangesTest(t, nil, nil)
	var createAttributes virtual.Attributes
	createAttributes.SetFileType(filesystem.FileTypeFIFO)
	_, _, s := e.root.VirtualMknod(e.ctx, path.MustNewComponent("fifo"), &createAttributes, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	_, err := e.recorder.Finish(e.ctx, e.uploader, e.digestFunction, nil)
	testutil.RequirePrefixedStatus(t, status.Error(codes.FailedPrecondition, "Path \"fifo\" is neither a regular file nor a symbolic link"), err)
}

func TestChangesConfinedToDeclaredOutputs(t *testing.T) {
	for _, tc := range []struct {
		name     string
		confined bool
	}{
		{"output", true}, {"empty", false}, {"sibling", false}, {"written", false}, {"removed", false}, {"link", false}, {"cleaned", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newInputRootChangesTest(t, []string{"input"}, nil)
			dir := e.mkdir(t, e.root, "out")
			e.create(t, dir, "result", "built")
			switch tc.name {
			case "empty":
				e.mkdir(t, e.root, "marker")
			case "sibling":
				e.mkdir(t, e.root, "out-extra")
			case "written":
				e.overwrite(t, e.root, "input", "changed")
			case "removed":
				e.remove(t, e.root, "input")
			case "link":
				e.symlink(t, e.root, "link", "out")
			case "cleaned":
				e.create(t, e.root, "scratch", "temp")
				e.remove(t, e.root, "scratch")
			}
			ok, err := e.recorder.ConfinedTo(func(p string) bool { return p == "out" })
			require.NoError(t, err)
			require.Equal(t, tc.confined, ok)
		})
	}
}
