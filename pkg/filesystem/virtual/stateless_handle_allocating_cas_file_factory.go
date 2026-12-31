package virtual

import (
	"context"
	"io"
	"sync"
	"sync/atomic"

	"github.com/buildbarn/bb-storage/pkg/digest"
)

// NewRecordingCASFileFactory gives immutable data files separate FUSE
// identities. Two names with equal contents must never share open state.
// Executables retain the shared cache and full content dependencies.
func NewRecordingCASFileFactory(base CASFileFactory, handles *FUSEStatefulHandleAllocator) CASFileFactory {
	return &recordingCASFileFactory{base: base, handles: handles, shared: NewStatelessHandleAllocatingCASFileFactory(base, handles.New())}
}

type recordingCASFileFactory struct {
	base, shared CASFileFactory
	handles      *FUSEStatefulHandleAllocator
}

func (f *recordingCASFileFactory) LookupFile(d digest.Digest, executable bool, monitor FileReadMonitor) LinkableLeaf {
	if executable {
		return f.shared.LookupFile(d, true, monitor)
	}
	leaf := f.base.LookupFile(d, false, nil)
	if monitor != nil {
		leaf = &readMonitoringLinkableLeaf{LinkableLeaf: leaf, monitor: monitor}
	}
	return &recordingCASLeaf{LinkableLeaf: f.handles.New().AsLinkableLeaf(leaf)}
}

// Wrap the handle itself so hard links also promote the dependency.
// Opening is sufficient even if passthrough or the page cache serves all reads.
type recordingCASLeaf struct {
	LinkableLeaf
	content atomic.Bool
}

func (l *recordingCASLeaf) Link() Status {
	l.content.Store(true)
	return l.LinkableLeaf.Link()
}
func (l *recordingCASLeaf) VirtualOpenSelf(ctx context.Context, access ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	l.content.Store(true)
	return l.LinkableLeaf.VirtualOpenSelf(ctx, access, options, requested, attributes)
}
func (l *recordingCASLeaf) VirtualRead(ctx context.Context, buf []byte, off uint64) (int, bool, Status) {
	l.content.Store(true)
	return l.LinkableLeaf.VirtualRead(ctx, buf, off)
}

type statelessHandleAllocatingCASFileFactory struct {
	base      CASFileFactory
	allocator StatelessHandleAllocator
}

// NewStatelessHandleAllocatingCASFileFactory creates a decorator for
// CASFileFactory that creates read-only files for files stored in the
// Content Addressable Storage that have a stateless handle associated
// with them.
//
// This decorator is intended to be used in places where CASFileFactory
// is used to place files in mutable directories that properly track
// lifetimes of files. By making these files stateless, as opposed to
// resolvable, implementations of HandleAllocator may deduplicate
// multiple instances of the same file in the file system.
func NewStatelessHandleAllocatingCASFileFactory(base CASFileFactory, allocation StatelessHandleAllocation) CASFileFactory {
	cff := &statelessHandleAllocatingCASFileFactory{
		base: base,
	}
	cff.allocator = allocation.AsStatelessAllocator()
	return cff
}

func (cff *statelessHandleAllocatingCASFileFactory) LookupFile(blobDigest digest.Digest, isExecutable bool, readMonitor FileReadMonitor) LinkableLeaf {
	leaf := cff.base.LookupFile(blobDigest, isExecutable, nil)
	if readMonitor != nil {
		leaf = &readMonitoringLinkableLeaf{
			LinkableLeaf: leaf,
			monitor:      readMonitor,
		}
	}
	return cff.allocator.
		New(&casFileID{
			blobDigest:   blobDigest,
			isExecutable: isExecutable,
		}).
		AsLinkableLeaf(leaf)
}

// casFileID is capable of converting the parameters that were used to
// construct a file through CASFileFactory to a unique identifier to be
// provided to StatelessHandleAllocator.
type casFileID struct {
	blobDigest   digest.Digest
	isExecutable bool
}

func (id *casFileID) WriteTo(w io.Writer) (nTotal int64, err error) {
	n, _ := ByteSliceID(id.blobDigest.GetKey(digest.KeyWithInstance)).WriteTo(w)
	nTotal += n
	if id.isExecutable {
		n, _ := w.Write([]byte{1})
		nTotal += int64(n)
	} else {
		n, _ := w.Write([]byte{0})
		nTotal += int64(n)
	}
	return nTotal, err
}

// readMonitoringLinkableLeaf is a decorator for LinkableLeaf that reports
// read operations against files to a FileReadMonitor.
type readMonitoringLinkableLeaf struct {
	LinkableLeaf
	once    sync.Once
	monitor FileReadMonitor
}

func (l *readMonitoringLinkableLeaf) reportRead() {
	l.monitor()
	l.monitor = nil
}

func (l *readMonitoringLinkableLeaf) VirtualRead(ctx context.Context, buf []byte, off uint64) (int, bool, Status) {
	l.once.Do(l.reportRead)
	return l.LinkableLeaf.VirtualRead(ctx, buf, off)
}
