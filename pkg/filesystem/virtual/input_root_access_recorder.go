package virtual

import (
	"context"
	"slices"
	"strings"
	"sync"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"

	"google.golang.org/protobuf/types/known/emptypb"
)

// InputRootAccessRecorderVersion is the version of the facts that
// InputRootAccessRecorder records, and of the way in which it records
// them. It is to be changed whenever a change to the recorder may cause
// it to record different facts for the same execution of an action.
//
// Input roots whose files an action can write (see
// NewCopyOnWriteCASFileFactory) are recorded by the same version: the
// runners that provide them advertise a platform property of their own
// (see InputRootChangesRecorder), so that an action that is executed
// in such an input root has a different platform, and thus different
// keys, than one that is not.
const InputRootAccessRecorderVersion = "v2"

// InputRootAccessRecorder records which parts of the initial contents
// of an input root an action observes through the virtual file system:
// every name it resolves, and what that name resolves to, and every
// directory it lists, and what that directory contains.
//
// Only the initial contents of the input root are recorded. Names that
// the action itself creates, replaces or removes are not recorded once
// that has happened, as they no longer tell anything about the input
// root. Files and directories that are created by the worker before
// the action starts (e.g., parent directories of outputs) are not part
// of the initial contents either.
//
// Recording is attached to a directory through
// InMemoryPrepopulatedDirectory's RecordInputRootAccesses(), which
// causes the directory and all of its descendants that are part of its
// initial contents to be recorded.
type InputRootAccessRecorder struct {
	lock      sync.Mutex
	finished  bool
	exactOnly bool
	tracked   map[string]*recordingCASLeaf
	lookups   map[string]*inputrootaccess.Lookup
	listings  map[string]*inputrootaccess.Listing
}

// NewInputRootAccessRecorder creates an InputRootAccessRecorder that
// has recorded nothing yet.
func NewInputRootAccessRecorder() *InputRootAccessRecorder {
	return &InputRootAccessRecorder{
		lookups:  map[string]*inputrootaccess.Lookup{},
		listings: map[string]*inputrootaccess.Listing{},
	}
}

func (r *InputRootAccessRecorder) addLookup(lookup *inputrootaccess.Lookup, tracked *recordingCASLeaf) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.finished {
		if _, ok := r.lookups[lookup.Path]; !ok {
			r.lookups[lookup.Path] = lookup
			if tracked != nil && lookup.GetFile() != nil {
				if r.tracked == nil {
					r.tracked = make(map[string]*recordingCASLeaf)
				}
				r.tracked[lookup.Path] = tracked
			}
		}
	}
}

func (r *InputRootAccessRecorder) hasListing(p string) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	_, ok := r.listings[p]
	return ok || r.finished
}

func (r *InputRootAccessRecorder) addListing(listing *inputrootaccess.Listing) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.finished {
		if _, ok := r.listings[listing.Path]; !ok {
			r.listings[listing.Path] = listing
		}
	}
}

// Finish recording, and return what was recorded in canonical form.
// Accesses that happen after this method is called are not recorded.
// It should therefore only be called once nothing of the action that
// could still access the input root is running.
func (r *InputRootAccessRecorder) Finish() *inputrootaccess.Record {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.finished {
		for name, leaf := range r.tracked {
			r.lookups[name].GetFile().MetadataOnly = !leaf.content.Load()
		}
		r.tracked = nil
		r.finished = true
	}

	record := &inputrootaccess.Record{
		ExactOnly: r.exactOnly,
		Lookups:   make([]*inputrootaccess.Lookup, 0, len(r.lookups)),
		Listings:  make([]*inputrootaccess.Listing, 0, len(r.listings)),
	}
	for _, lookup := range r.lookups {
		record.Lookups = append(record.Lookups, lookup)
	}
	slices.SortFunc(record.Lookups, func(a, b *inputrootaccess.Lookup) int {
		return strings.Compare(a.Path, b.Path)
	})
	for _, listing := range r.listings {
		record.Listings = append(record.Listings, listing)
	}
	slices.SortFunc(record.Listings, func(a, b *inputrootaccess.Listing) int {
		return strings.Compare(a.Path, b.Path)
	})
	return record
}

// inputRootAccessRecordingState is attached to an
// inMemoryPrepopulatedDirectory that is part of the initial contents of
// an input root whose accesses are recorded. It is only accessed while
// the directory's lock is held.
type inputRootAccessRecordingState struct {
	recorder *InputRootAccessRecorder
	path     string

	// The children the directory had when recording started, which
	// is when the directory's contents were initialized. Nil if the
	// directory has not been initialized yet.
	initialChildren map[NormalizedComponent]inputRootAccessRecordingInitialChild
}

type inputRootAccessRecordingInitialChild struct {
	name  path.Component
	child inMemoryDirectoryChild
}

func (s *inputRootAccessRecordingState) childPath(name path.Component) string {
	if s.path == "" {
		return name.String()
	}
	return s.path + "/" + name.String()
}

// start recording accesses to a directory, whose contents have just
// been initialized. All child directories that are part of the initial
// contents are recorded as well.
func (s *inputRootAccessRecordingState) start(contents *inMemoryDirectoryContents) {
	s.initialChildren = make(map[NormalizedComponent]inputRootAccessRecordingInitialChild, len(contents.entriesMap))
	for normalizedName, entry := range contents.entriesMap {
		s.initialChildren[normalizedName] = inputRootAccessRecordingInitialChild{
			name:  entry.name,
			child: entry.child,
		}
		if directory, _ := entry.child.GetPair(); directory != nil {
			directory.startRecordingInputRootAccesses(&inputRootAccessRecordingState{
				recorder: s.recorder,
				path:     s.childPath(entry.name),
			})
		}
	}
}

// recordLookup records that a name in the directory was resolved,
// given the entry the directory currently has under that name, if any.
// Nothing is recorded if the name now refers to something other than
// what was part of the initial contents.
func (s *inputRootAccessRecordingState) recordLookup(ctx context.Context, normalizedName NormalizedComponent, name path.Component, entry *inMemoryDirectoryEntry) {
	initialChild, isInitial := s.initialChildren[normalizedName]
	lookup := inputrootaccess.Lookup{Path: s.childPath(name)}
	if isInitial {
		if entry == nil || entry.child != initialChild.child {
			// The action removed or replaced the initial
			// child. What it now resolves to tells
			// nothing about the input root.
			return
		}
		describeInputRootAccessLookup(ctx, initialChild.child, &lookup)
	} else {
		if entry != nil {
			// The name was created after the action
			// started, by the action or by the worker.
			return
		}
		lookup.Result = &inputrootaccess.Lookup_Absent{Absent: &emptypb.Empty{}}
	}
	_, leaf := initialChild.child.GetPair()
	tracked, _ := leaf.(*recordingCASLeaf)
	s.recorder.addLookup(&lookup, tracked)
}

// A move may deliver a file to an output without opening it. For a
// directory the descendants may not even have been instantiated.
func (s *inputRootAccessRecordingState) moving(name NormalizedComponent, entry *inMemoryDirectoryEntry) {
	initial, ok := s.initialChildren[name]
	if !ok || entry == nil || entry.child != initial.child {
		return
	}
	dir, leaf := initial.child.GetPair()
	if dir != nil {
		s.recorder.lock.Lock()
		if !s.recorder.finished {
			s.recorder.exactOnly = true
		}
		s.recorder.lock.Unlock()
	} else if tracked, ok := leaf.(*recordingCASLeaf); ok {
		tracked.content.Store(true)
	}
}

// recordListing records the initial contents of the directory, as its
// contents were listed.
func (s *inputRootAccessRecordingState) recordListing(ctx context.Context, hiddenFilesMatcher StringMatcher) {
	if s.recorder.hasListing(s.path) {
		return
	}
	listing := inputrootaccess.Listing{
		Path:    s.path,
		Entries: make([]*inputrootaccess.Listing_Entry, 0, len(s.initialChildren)),
	}
	for _, initialChild := range s.initialChildren {
		entryType := inputrootaccess.Listing_DIRECTORY
		if _, leaf := initialChild.child.GetPair(); leaf != nil {
			if hiddenFilesMatcher(initialChild.name.String()) {
				continue
			}
			var attributes Attributes
			leaf.VirtualGetAttributes(ctx, AttributesMaskFileType, &attributes)
			switch attributes.GetFileType() {
			case filesystem.FileTypeRegularFile:
				entryType = inputrootaccess.Listing_FILE
			case filesystem.FileTypeSymlink:
				entryType = inputrootaccess.Listing_SYMLINK
			default:
				entryType = inputrootaccess.Listing_OTHER
			}
		}
		listing.Entries = append(listing.Entries, &inputrootaccess.Listing_Entry{
			Name: initialChild.name.String(),
			Type: entryType,
		})
	}
	slices.SortFunc(listing.Entries, func(a, b *inputrootaccess.Listing_Entry) int {
		return strings.Compare(a.Name, b.Name)
	})
	s.recorder.addListing(&listing)
}

// inputRootAccessRecordingAttributesMask is the set of attributes that
// is needed to describe what a name resolved to.
const inputRootAccessRecordingAttributesMask = AttributesMaskFileType | AttributesMaskPermissions | AttributesMaskSymlinkTarget

func describeInputRootAccessLookup(ctx context.Context, child inMemoryDirectoryChild, lookup *inputrootaccess.Lookup) {
	_, leaf := child.GetPair()
	if leaf == nil {
		lookup.Result = &inputrootaccess.Lookup_Directory{Directory: &emptypb.Empty{}}
		return
	}

	var attributes Attributes
	leaf.VirtualGetAttributes(ctx, inputRootAccessRecordingAttributesMask, &attributes)
	switch attributes.GetFileType() {
	case filesystem.FileTypeRegularFile:
		file := &inputrootaccess.Lookup_File{}
		getInitialCASFile := ApplyGetInitialCASFile{}
		if leaf.VirtualApply(&getInitialCASFile) {
			// The action may write this file. Record what
			// the input root provided, as that is what the
			// action may have observed, and never what the
			// action has made of it since.
			file.IsExecutable = getInitialCASFile.IsExecutable
			file.Digest = &remoteexecution.Digest{
				Hash:      getInitialCASFile.Digest.GetHashString(),
				SizeBytes: getInitialCASFile.Digest.GetSizeBytes(),
			}
			lookup.Result = &inputrootaccess.Lookup_File_{File: file}
			return
		}
		if permissions, ok := attributes.GetPermissions(); ok {
			file.IsExecutable = permissions&PermissionsExecute != 0
		}
		// Files that are part of the initial contents of an
		// input root are backed by exactly one object in the
		// Content Addressable Storage. Leave the digest unset
		// if that is not the case, so that the record cannot
		// be mistaken to hold for any contents.
		getContainingDigests := ApplyGetContainingDigests{Context: ctx}
		if leaf.VirtualApply(&getContainingDigests) && getContainingDigests.Err == nil {
			if digests := getContainingDigests.ContainingDigests.Items(); len(digests) == 1 {
				file.Digest = &remoteexecution.Digest{
					Hash:      digests[0].GetHashString(),
					SizeBytes: digests[0].GetSizeBytes(),
				}
			}
		}
		lookup.Result = &inputrootaccess.Lookup_File_{File: file}
	case filesystem.FileTypeSymlink:
		symlink := &inputrootaccess.Lookup_Symlink{}
		if target, ok := attributes.GetSymlinkTarget(); ok {
			symlink.Target = getSymlinkTargetAsReadlinkReturnsIt(target)
		}
		lookup.Result = &inputrootaccess.Lookup_Symlink_{Symlink: symlink}
	default:
		lookup.Result = &inputrootaccess.Lookup_Other{Other: &emptypb.Empty{}}
	}
}

// getSymlinkTargetAsReadlinkReturnsIt converts the target of a symbolic
// link to the form in which readlink() returns it.
func getSymlinkTargetAsReadlinkReturnsIt(target path.Parser) string {
	targetPath, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
	if err := path.Resolve(target, scopeWalker); err != nil {
		return ""
	}
	return targetPath.GetUNIXString()
}
