package virtual

import (
	"context"
	"strconv"
	"strings"

	"github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type casInitialContentsFetcherOptions struct {
	context        context.Context
	casFileFactory CASFileFactory
	shared         CASFileFactory
	symlinkFactory SymlinkFactory
	digestFunction digest.Function
}

// ExecutableTree is a path in a command-bound set of immutable directories.
// A nil tree keeps the default action-local handles.
type ExecutableTree struct {
	children map[string]*ExecutableTree
	expected string
	shared   bool
}

// SharedExecutableTrees reads only the setup arguments before the program.
func SharedExecutableTrees(argv []string) *ExecutableTree {
	if len(argv) < 4 || argv[0] != "/bin/sh" {
		return nil
	}
	var root *ExecutableTree
	for _, arg := range argv[2:] {
		value, ok := strings.CutPrefix(arg, "--cas-tree=")
		if !ok {
			break
		}
		expected, at, ok := strings.Cut(value, ":")
		if !ok || expected == "" || at == "" {
			return nil
		}
		if root == nil {
			root = &ExecutableTree{}
		}
		node := root
		for _, part := range strings.Split(at, "/") {
			if node.children == nil {
				node.children = map[string]*ExecutableTree{}
			}
			if node.children[part] == nil {
				node.children[part] = &ExecutableTree{}
			}
			node = node.children[part]
		}
		node.expected = expected
	}
	return root
}

func (t *ExecutableTree) Shared() bool { return t != nil && t.shared }
func (t *ExecutableTree) Child(name string, d digest.Digest) *ExecutableTree {
	if t == nil || t.shared {
		return t
	}
	child := t.children[name]
	if child == nil || child.expected == "" {
		return child
	}
	if child.expected != d.GetHashString()+"/"+strconv.FormatInt(d.GetSizeBytes(), 10) {
		return nil
	}
	return &ExecutableTree{shared: true}
}

type casInitialContentsFetcher struct {
	tree            *ExecutableTree
	options         *casInitialContentsFetcherOptions
	directoryWalker cas.DirectoryWalker
}

// NewCASInitialContentsFetcher creates an InitialContentsFetcher that
// lazily instantiates a full directory hierarchy based on directory
// objects stored in the Content Addressable Storage (CAS).
//
// Upon request, it loads the root directory of the tree and converts
// all of the children to either additional InitialContentFetchers
// (directories), FileBackedFiles (regular files) or Symlinks (symbolic
// links).
func NewCASInitialContentsFetcher(ctx context.Context, directoryWalker cas.DirectoryWalker, casFileFactory CASFileFactory, symlinkFactory SymlinkFactory, digestFunction digest.Function) InitialContentsFetcher {
	return NewCASInitialContentsFetcherWithExecutables(ctx, directoryWalker, casFileFactory, symlinkFactory, digestFunction, nil, nil)
}

func NewCASInitialContentsFetcherWithExecutables(ctx context.Context, directoryWalker cas.DirectoryWalker, casFileFactory CASFileFactory, symlinkFactory SymlinkFactory, digestFunction digest.Function, tree *ExecutableTree, shared CASFileFactory) InitialContentsFetcher {
	return &casInitialContentsFetcher{tree: tree,
		options: &casInitialContentsFetcherOptions{
			context: ctx, shared: shared,
			casFileFactory: casFileFactory,
			symlinkFactory: symlinkFactory,
			digestFunction: digestFunction,
		},
		directoryWalker: directoryWalker,
	}
}

func (icf *casInitialContentsFetcher) fetchContentsUnwrapped(fileReadMonitorFactory FileReadMonitorFactory) (map[path.Component]InitialChild, error) {
	directory, err := icf.directoryWalker.GetDirectory(icf.options.context)
	if err != nil {
		return nil, err
	}

	// Create InitialContentsFetchers for all child directories.
	// These can yield even more InitialContentsFetchers for
	// grandchildren.
	children := make(map[path.Component]InitialChild, len(directory.Directories)+len(directory.Files)+len(directory.Symlinks))
	for _, entry := range directory.Directories {
		component, ok := path.NewComponent(entry.Name)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "Directory %#v has an invalid name", entry.Name)
		}
		if _, ok := children[component]; ok {
			return nil, status.Errorf(codes.InvalidArgument, "Directory contains multiple children named %#v", entry.Name)
		}

		childDigest, err := icf.options.digestFunction.NewDigestFromProto(entry.Digest)
		if err != nil {
			return nil, util.StatusWrapf(err, "Failed to obtain digest for directory %#v", entry.Name)
		}
		children[component] = InitialChild{}.FromDirectory(&casInitialContentsFetcher{
			options: icf.options, tree: icf.tree.Child(entry.Name, childDigest),
			directoryWalker: icf.directoryWalker.GetChild(childDigest),
		})
	}

	// Ensure that leaves are properly unlinked if this method fails.
	leavesToUnlink := make([]LinkableLeaf, 0, len(directory.Files)+len(directory.Symlinks))
	defer func() {
		for _, leaf := range leavesToUnlink {
			leaf.Unlink()
		}
	}()

	// Create Content Addressable Storage backed read-only files.
	for _, entry := range directory.Files {
		component, ok := path.NewComponent(entry.Name)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "File %#v has an invalid name", entry.Name)
		}
		if _, ok := children[component]; ok {
			return nil, status.Errorf(codes.InvalidArgument, "Directory contains multiple children named %#v", entry.Name)
		}

		childDigest, err := icf.options.digestFunction.NewDigestFromProto(entry.Digest)
		if err != nil {
			return nil, util.StatusWrapf(err, "Failed to obtain digest for file %#v", entry.Name)
		}
		factory := icf.options.casFileFactory
		monitor := fileReadMonitorFactory(component)
		if entry.IsExecutable && monitor == nil && icf.tree.Shared() && icf.options.shared != nil {
			factory = icf.options.shared
		}
		leaf := factory.LookupFile(childDigest, entry.IsExecutable, monitor)
		children[component] = InitialChild{}.FromLeaf(leaf)
		leavesToUnlink = append(leavesToUnlink, leaf)
	}

	// Create symbolic links.
	for _, entry := range directory.Symlinks {
		component, ok := path.NewComponent(entry.Name)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "Symlink %#v has an invalid name", entry.Name)
		}
		if _, ok := children[component]; ok {
			return nil, status.Errorf(codes.InvalidArgument, "Directory contains multiple children named %#v", entry.Name)
		}

		leaf, err := icf.options.symlinkFactory.LookupSymlink(path.UNIXFormat.NewParser(entry.Target))
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "Failed to look up symlink named %#v", entry.Name)
		}
		children[component] = InitialChild{}.FromLeaf(leaf)
		leavesToUnlink = append(leavesToUnlink, leaf)
	}

	leavesToUnlink = nil
	return children, nil
}

func (icf *casInitialContentsFetcher) FetchContents(fileReadMonitorFactory FileReadMonitorFactory) (map[path.Component]InitialChild, error) {
	children, err := icf.fetchContentsUnwrapped(fileReadMonitorFactory)
	if err != nil {
		return nil, util.StatusWrap(err, icf.directoryWalker.GetDescription())
	}
	return children, nil
}

func (icf *casInitialContentsFetcher) VirtualApply(data any) bool {
	switch p := data.(type) {
	case *ApplyGetContainingDigests:
		gatherer := casContainingDigestsGatherer{
			context:             p.Context,
			digestFunction:      icf.options.digestFunction,
			digests:             digest.NewSetBuilder(0),
			directoriesGathered: map[digest.Digest]struct{}{},
		}
		if err := gatherer.traverse(icf.directoryWalker); err == nil {
			p.ContainingDigests = gatherer.digests.Build()
		} else {
			p.Err = err
		}
	default:
		return false
	}
	return true
}

// casContainingDigestsGatherer is used by casInitialContentsFetcher's
// implementation of ApplyGetContainingDigests to compute the transitive
// closure of digests referenced by a hierarchy of Directory objects.
type casContainingDigestsGatherer struct {
	context             context.Context
	digestFunction      digest.Function
	digests             digest.SetBuilder
	directoriesGathered map[digest.Digest]struct{}
}

func (g *casContainingDigestsGatherer) traverse(directoryWalker cas.DirectoryWalker) error {
	// Add the directory itself.
	g.digests.Add(directoryWalker.GetContainingDigest())

	directory, err := directoryWalker.GetDirectory(g.context)
	if err != nil {
		return util.StatusWrap(err, directoryWalker.GetDescription())
	}

	// Recursively traverse all child directories. Ignore
	// directories that were processed before, as we don't want to
	// be tricked into performing an exponential number of
	// traversals against malicious Tree objects.
	for _, entry := range directory.Directories {
		childDigest, err := g.digestFunction.NewDigestFromProto(entry.Digest)
		if err != nil {
			return util.StatusWrapf(err, "%s: Failed to obtain digest for directory %#v", directoryWalker.GetDescription(), entry.Name)
		}
		if _, ok := g.directoriesGathered[childDigest]; !ok {
			g.directoriesGathered[childDigest] = struct{}{}
			if err := g.traverse(directoryWalker.GetChild(childDigest)); err != nil {
				return err
			}
		}
	}

	for _, entry := range directory.Files {
		childDigest, err := g.digestFunction.NewDigestFromProto(entry.Digest)
		if err != nil {
			return util.StatusWrapf(err, "%s: Failed to obtain digest for file %#v", directoryWalker.GetDescription(), entry.Name)
		}
		g.digests.Add(childDigest)
	}

	return nil
}
