package virtual

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// InputRootChangesRecorderVersion is the version of the changes that
// InputRootChangesRecorder computes, and of the input root that the
// action is given to change. It is to be changed whenever a change to
// the recorder, or to how the files of an input root can be written,
// may cause different changes to be computed for the same execution of
// an action.
const InputRootChangesRecorderVersion = "v1"

// InputRootChangesRecorder computes the changes an action made to its
// input root: every path at which it wrote, created, linked, renamed
// or removed a file, a symbolic link or a directory. The changes are
// the action's effects, and not a comparison of the input root before
// and after: a file of the input root the action wrote is a change,
// even if it holds the contents and permissions it had before. This
// requires the files of the input root to be created by a
// CASFileFactory returned by NewCopyOnWriteCASFileFactory(), as those
// report whether they were modified. Other files of the input root
// cannot be written.
//
// The input root is what the directory holds when recording starts,
// including anything the worker created in it before the action
// started (e.g., parent directories of outputs, and "dev").
//
// Recording is attached to a directory through
// PrepopulatedDirectory.RecordInputRootChanges(). For every directory
// whose contents are loaded, the children it had when recording
// started, or when its contents were loaded afterwards, are kept. Once
// the action has finished, Finish() compares these with what the
// directory holds then, by the identity of each child. Directories
// whose contents were never loaded, and that are still at their
// original place, are not visited, so that the cost of computing the
// changes is proportional to what the action touched, and not to the
// size of the input root.
type InputRootChangesRecorder struct {
	lock sync.Mutex
	root *inMemoryPrepopulatedDirectory
}

// NewInputRootChangesRecorder creates an InputRootChangesRecorder that
// is not attached to an input root yet.
func NewInputRootChangesRecorder() *InputRootChangesRecorder {
	return &InputRootChangesRecorder{}
}

func (r *InputRootChangesRecorder) attach(root *inMemoryPrepopulatedDirectory) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.root != nil {
		return status.Error(codes.FailedPrecondition, "Recorder is already attached to an input root")
	}
	r.root = root
	return nil
}

// ConfinedTo reports whether all remaining changes lie under allowed
// paths. It checks new directories themselves, including empty ones, and
// hidden entries. Call after the action stops, as for Finish. It skips
// allowed subtrees and never uploads anything.
func (r *InputRootChangesRecorder) ConfinedTo(allowed func(string) bool) (bool, error) {
	r.lock.Lock()
	root := r.root
	r.lock.Unlock()
	if root == nil || allowed == nil {
		return false, status.Error(codes.FailedPrecondition, "Missing changes recorder root or output policy")
	}
	w := inputRootChangesWalker{allowed: allowed}
	if err := w.walkInitialDirectory(root, ""); err != nil {
		return false, err
	}
	return !w.outside, nil
}

// Finish computes the changes the action made to the input root. Every
// file the changes say was written is uploaded to the Content
// Addressable Storage, so that its contents can be read by its digest.
// The writableFileUploadDelay channel bounds how long uploading waits
// for files that are still opened for writing, as with outputs.
//
// It should only be called once nothing of the action that could
// still change the input root is running.
func (r *InputRootChangesRecorder) Finish(ctx context.Context, uploader cas.BlobUploader, digestFunction digest.Function, writableFileUploadDelay <-chan struct{}) (*inputrootaccess.Changes, error) {
	r.lock.Lock()
	root := r.root
	r.lock.Unlock()
	if root == nil {
		return nil, status.Error(codes.FailedPrecondition, "Recorder is not attached to an input root")
	}

	w := inputRootChangesWalker{
		context:            ctx,
		hiddenFilesMatcher: root.subtree.filesystem.hiddenFilesMatcher,
	}
	if err := w.walkInitialDirectory(root, ""); err != nil {
		return nil, err
	}

	// Upload the files that were written, without holding any of
	// the locks of the directories, as uploading may wait for the
	// files to be closed.
	for _, written := range w.writtenFiles {
		p := ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            uploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		if !written.leaf.VirtualApply(&p) {
			return nil, status.Errorf(codes.Internal, "File %#v cannot be uploaded", written.change.Path)
		}
		if p.Err != nil {
			return nil, util.StatusWrapf(p.Err, "Failed to upload file %#v", written.change.Path)
		}
		written.change.GetWritten().Digest = p.Digest.GetProto()
	}

	slices.SortFunc(w.changes, func(a, b *inputrootaccess.Change) int {
		return strings.Compare(a.Path, b.Path)
	})
	return &inputrootaccess.Changes{Changes: w.changes}, nil
}

// inputRootChangesState is attached to an inMemoryPrepopulatedDirectory
// that is part of an input root whose changes are recorded, when the
// directory is part of the input root as it was when recording started.
// It is only accessed while the directory's lock is held.
type inputRootChangesState struct {
	// The children the directory had when recording started, or
	// when its contents were loaded, whichever came last. Nil if
	// the directory's contents have not been loaded yet.
	initialChildren map[NormalizedComponent]inputRootChangesInitialChild
}

type inputRootChangesInitialChild struct {
	name  path.Component
	child inMemoryDirectoryChild
}

// start keeping the initial children of a directory, whose contents
// are loaded. Recording starts for each child directory as well. The
// caller must hold the lock of the directory.
func (s *inputRootChangesState) start(contents *inMemoryDirectoryContents) {
	s.initialChildren = make(map[NormalizedComponent]inputRootChangesInitialChild, len(contents.entriesMap))
	for normalizedName, entry := range contents.entriesMap {
		s.initialChildren[normalizedName] = inputRootChangesInitialChild{
			name:  entry.name,
			child: entry.child,
		}
		if directory, _ := entry.child.GetPair(); directory != nil {
			directory.lock.Lock()
			directory.startRecordingInputRootChanges(&inputRootChangesState{})
			directory.lock.Unlock()
		}
	}
}

// inputRootChangesEntry is a child of a directory, as it was when the
// directory was visited by inputRootChangesWalker.
type inputRootChangesEntry struct {
	name           path.Component
	normalizedName NormalizedComponent
	child          inMemoryDirectoryChild
}

type inputRootChangesWrittenFile struct {
	change *inputrootaccess.Change
	leaf   LinkableLeaf
}

// inputRootChangesWalker walks over an input root once the action has
// finished, collecting the changes the action made to it.
type inputRootChangesWalker struct {
	allowed            func(string) bool
	outside            bool
	context            context.Context
	hiddenFilesMatcher StringMatcher
	changes            []*inputrootaccess.Change
	writtenFiles       []inputRootChangesWrittenFile
}

func inputRootChangesChildPath(parentPath string, name path.Component) string {
	if parentPath == "" {
		return name.String()
	}
	return parentPath + "/" + name.String()
}

func getInputRootChangesEntries(contents *inMemoryDirectoryContents) []inputRootChangesEntry {
	entries := make([]inputRootChangesEntry, 0, len(contents.entriesMap))
	for entry := contents.entriesList.next; entry != &contents.entriesList; entry = entry.next {
		entries = append(entries, inputRootChangesEntry{
			name:           entry.name,
			normalizedName: entry.normalizedName,
			child:          entry.child,
		})
	}
	return entries
}

func (w *inputRootChangesWalker) isHiddenLeaf(child inMemoryDirectoryChild, name path.Component) bool {
	_, leaf := child.GetPair()
	return w.allowed == nil && leaf != nil && w.hiddenFilesMatcher(name.String())
}

// walkInitialDirectory collects the changes made to a directory that
// is at the place it had in the input root, beneath directories that
// are at theirs.
func (w *inputRootChangesWalker) walkInitialDirectory(d *inMemoryPrepopulatedDirectory, p string) error {
	d.lock.Lock()
	if d.initialContentsFetcher != nil {
		// The contents of the directory were never loaded,
		// meaning that nothing in it was changed.
		d.lock.Unlock()
		return nil
	}
	s := d.inputRootChanges
	if s == nil || s.initialChildren == nil {
		d.lock.Unlock()
		return status.Errorf(codes.Internal, "Initial contents of directory %#v were not kept", p)
	}
	initialChildren := s.initialChildren
	entries := getInputRootChangesEntries(&d.contents)
	d.lock.Unlock()

	// Children of the input root that are no longer present.
	present := make(map[NormalizedComponent]struct{}, len(entries))
	for _, entry := range entries {
		present[entry.normalizedName] = struct{}{}
	}
	for normalizedName, initialChild := range initialChildren {
		if _, ok := present[normalizedName]; !ok && !w.isHiddenLeaf(initialChild.child, initialChild.name) {
			childPath := inputRootChangesChildPath(p, initialChild.name)
			if w.allowed != nil {
				if !w.allowed(childPath) {
					w.outside = true
					return nil
				}
				continue
			}
			w.addRemoved(childPath)
		}
	}

	for _, entry := range entries {
		if w.isHiddenLeaf(entry.child, entry.name) {
			continue
		}
		childPath := inputRootChangesChildPath(p, entry.name)
		if w.allowed != nil && w.allowed(childPath) {
			continue
		}
		initialChild, hadInitialChild := initialChildren[entry.normalizedName]
		if w.allowed != nil && (!hadInitialChild || initialChild.child != entry.child || initialChild.name != entry.name) {
			w.outside = true
			return nil
		}
		directory, leaf := entry.child.GetPair()
		if hadInitialChild && initialChild.child == entry.child {
			// The input root's own child.
			if directory != nil {
				if err := w.walkInitialDirectory(directory, childPath); err != nil || w.outside {
					return err
				}
			} else {
				getInitialCASFile := ApplyGetInitialCASFile{}
				if leaf.VirtualApply(&getInitialCASFile) && getInitialCASFile.Modified {
					if w.allowed != nil {
						w.outside = true
						return nil
					}
					if err := w.addLeaf(leaf, childPath); err != nil {
						return err
					}
				}
			}
			continue
		}

		if leaf != nil {
			// A file or symbolic link replaces whatever was
			// at this path.
			if err := w.addLeaf(leaf, childPath); err != nil {
				return err
			}
			continue
		}
		if hadInitialChild {
			// Another directory took the place of what the
			// input root held at this path.
			w.addRemoved(childPath)
		}
		if err := w.walkNewDirectory(directory, childPath); err != nil {
			return err
		}
	}
	return nil
}

// walkNewDirectory collects the contents of a directory that is not at
// the place it had in the input root, if any, as changes. The contents
// of the directory are loaded if they were not.
func (w *inputRootChangesWalker) walkNewDirectory(d *inMemoryPrepopulatedDirectory, p string) error {
	d.lock.Lock()
	contents, err := d.getContents()
	if err != nil {
		d.lock.Unlock()
		return util.StatusWrapf(err, "Failed to load contents of directory %#v", p)
	}
	entries := getInputRootChangesEntries(contents)
	d.lock.Unlock()

	for _, entry := range entries {
		if w.isHiddenLeaf(entry.child, entry.name) {
			continue
		}
		childPath := inputRootChangesChildPath(p, entry.name)
		if directory, leaf := entry.child.GetPair(); directory != nil {
			if err := w.walkNewDirectory(directory, childPath); err != nil {
				return err
			}
		} else if err := w.addLeaf(leaf, childPath); err != nil {
			return err
		}
	}
	return nil
}

func (w *inputRootChangesWalker) addRemoved(p string) {
	w.changes = append(w.changes, &inputrootaccess.Change{
		Path:   p,
		Change: &inputrootaccess.Change_Removed{Removed: &emptypb.Empty{}},
	})
}

// addLeaf records that a file or symbolic link is at a path. Files are
// uploaded once the walk has completed.
func (w *inputRootChangesWalker) addLeaf(leaf LinkableLeaf, p string) error {
	var attributes Attributes
	leaf.VirtualGetAttributes(w.context, AttributesMaskFileType|AttributesMaskPermissions|AttributesMaskSymlinkTarget, &attributes)
	switch attributes.GetFileType() {
	case filesystem.FileTypeRegularFile:
		written := &inputrootaccess.Change_Written{}
		if permissions, ok := attributes.GetPermissions(); ok {
			written.IsExecutable = permissions&PermissionsExecute != 0
		}
		change := &inputrootaccess.Change{
			Path:   p,
			Change: &inputrootaccess.Change_Written_{Written: written},
		}
		w.changes = append(w.changes, change)
		w.writtenFiles = append(w.writtenFiles, inputRootChangesWrittenFile{
			change: change,
			leaf:   leaf,
		})
	case filesystem.FileTypeSymlink:
		target, ok := attributes.GetSymlinkTarget()
		if !ok {
			return status.Errorf(codes.Internal, "Symbolic link %#v has no target", p)
		}
		w.changes = append(w.changes, &inputrootaccess.Change{
			Path: p,
			Change: &inputrootaccess.Change_Symlink_{
				Symlink: &inputrootaccess.Change_Symlink{
					Target: getSymlinkTargetAsReadlinkReturnsIt(target),
				},
			},
		})
	default:
		return status.Errorf(codes.FailedPrecondition, "Path %#v is neither a regular file nor a symbolic link, which changes to an input root cannot describe", p)
	}
	return nil
}
