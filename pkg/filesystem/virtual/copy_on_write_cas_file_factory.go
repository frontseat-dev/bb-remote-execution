package virtual

import (
	"context"
	"io"
	"sync"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type copyOnWriteCASFileFactory struct {
	base            CASFileFactory
	context         context.Context
	readInfo        cas.ReadInfo
	fileAllocator   FileAllocator
	handleAllocator StatefulHandleAllocator
	errorLogger     util.ErrorLogger
}

// NewCopyOnWriteCASFileFactory creates a decorator for CASFileFactory
// that makes the files it returns writable. Files start out being
// backed by the Content Addressable Storage (CAS). When a file is
// first opened for writing, truncated or written to, it is turned into
// a file that is allocated from the provided FileAllocator. The parts
// of such a file that are never written continue to be read from the
// CAS. The object in the CAS is never modified.
//
// As files may end up having contents of their own, every file that is
// returned has a stateful handle. Two files that are created from the
// same digest are thus distinct files in the file system, and writing
// one of them does not affect the other.
//
// The base CASFileFactory must return files without handles, and the
// FileAllocator must return files without handles as well.
func NewCopyOnWriteCASFileFactory(ctx context.Context, base CASFileFactory, readInfo cas.ReadInfo, fileAllocator FileAllocator, handleAllocator StatefulHandleAllocator, errorLogger util.ErrorLogger) CASFileFactory {
	return &copyOnWriteCASFileFactory{
		base:            base,
		context:         ctx,
		readInfo:        readInfo,
		fileAllocator:   fileAllocator,
		handleAllocator: handleAllocator,
		errorLogger:     errorLogger,
	}
}

func (cff *copyOnWriteCASFileFactory) LookupFile(blobDigest digest.Digest, isExecutable bool, readMonitor FileReadMonitor) LinkableLeaf {
	return cff.handleAllocator.New().AsLinkableLeaf(&copyOnWriteCASFile{
		factory:             cff,
		digest:              blobDigest,
		initialIsExecutable: isExecutable,
		readMonitor:         readMonitor,
		initial:             cff.base.LookupFile(blobDigest, isExecutable, nil),
		isExecutable:        isExecutable,
		linkCount:           1,
	})
}

// ApplyGetInitialCASFile is an operation for VirtualApply that returns
// the properties of the object in the Content Addressable Storage that
// a file was created from, regardless of whether the file has been
// written to since. It is only implemented by files that may have
// contents that differ from the object they were created from.
type ApplyGetInitialCASFile struct {
	// Outputs.
	Digest       digest.Digest
	IsExecutable bool

	// Whether the file has been opened for writing, truncated,
	// written or allocated, or has had its permissions set, since
	// it was created. This is also the case if doing so left its
	// contents and permissions as they were.
	Modified bool
}

// copyOnWriteCASFile is a file that is backed by the Content
// Addressable Storage until it is opened for writing, truncated or
// written to. From that point on, it is backed by a file that was
// allocated from a FileAllocator.
type copyOnWriteCASFile struct {
	factory             *copyOnWriteCASFileFactory
	digest              digest.Digest
	initialIsExecutable bool
	initial             LinkableLeaf

	readMonitorOnce sync.Once
	readMonitor     FileReadMonitor

	lock sync.RWMutex
	// The file that holds the contents once the file has been made
	// writable. Nil if the file is still backed by the CAS.
	writable LinkableLeaf
	// Whether the file is executable, for as long as it is backed
	// by the CAS. Files backed by the CAS don't track this, but
	// files returned by FileAllocator do.
	isExecutable bool
	// What needs to be added to the change ID of the file that
	// holds the contents, to account for the changes that it did
	// not see: changes of permissions while backed by the CAS, and
	// the file being made writable, which may truncate it.
	changeIDOffset uint64
	// The number of directory entries referring to this file.
	linkCount uint
	// The number of times the file is opened for reading, while
	// still being backed by the CAS. Files backed by the CAS don't
	// track this, but files returned by FileAllocator do.
	readersCount uint
	// Whether the permissions of the file have been set while it
	// was still backed by the CAS.
	permissionsSet bool
}

// getCurrent returns the leaf that currently holds the contents of the
// file, and whether that is the writable one.
func (f *copyOnWriteCASFile) getCurrent() (LinkableLeaf, bool) {
	f.lock.RLock()
	defer f.lock.RUnlock()
	if f.writable != nil {
		return f.writable, true
	}
	return f.initial, false
}

// makeWritableLocked turns a file that is backed by the CAS into one
// that is backed by a file returned by FileAllocator.
//
// If the file is truncated to zero bytes as part of the same
// operation, there is no need to preserve any of the original
// contents. Otherwise, the original contents are used to fill the
// holes of the new file, meaning that only the parts that are written
// take up space in the underlying storage.
func (f *copyOnWriteCASFile) makeWritableLocked(ctx context.Context, truncate bool, shareAccess ShareMask) Status {
	if f.linkCount == 0 && f.readersCount == 0 {
		// The file has been removed, and nothing has it open.
		return StatusErrStale
	}

	cff := f.factory
	holeSource := pool.ZeroHoleSource
	sizeBytes := int64(0)
	if !truncate {
		if sizeBytes = f.digest.GetSizeBytes(); sizeBytes > 0 {
			holeSource = &casHoleSource{
				factory:   cff,
				digest:    f.digest,
				sizeBytes: sizeBytes,
			}
		}
	}
	writable, err := cff.fileAllocator.NewFile(holeSource, f.isExecutable, uint64(sizeBytes), shareAccess)
	if err != nil {
		cff.errorLogger.Log(util.StatusWrapf(err, "Failed to make file with digest %s writable", f.digest))
		return StatusErrIO
	}

	// The new file has a link count of one, and is only opened by
	// the caller. Make it match the state of this file, which may
	// have been opened for reading, and may even have been removed
	// while still being opened.
	for i := uint(0); i < f.readersCount; i++ {
		if s := writable.VirtualOpenSelf(ctx, ShareMaskRead, &OpenExistingOptions{}, 0, &Attributes{}); s != StatusOK {
			panic("Failed to open newly allocated file")
		}
	}
	for i := uint(1); i < f.linkCount; i++ {
		if s := writable.Link(); s != StatusOK {
			panic("Failed to link newly allocated file")
		}
	}
	if f.linkCount == 0 {
		writable.Unlink()
	}
	f.readersCount = 0
	f.writable = writable
	f.changeIDOffset++
	return StatusOK
}

// getWritable returns the file that holds the contents of this file,
// making the file writable if it is still backed by the CAS.
func (f *copyOnWriteCASFile) getWritable(ctx context.Context) (LinkableLeaf, Status) {
	if current, isWritable := f.getCurrent(); isWritable {
		return current, StatusOK
	}

	f.lock.Lock()
	defer f.lock.Unlock()
	if f.writable == nil {
		if s := f.makeWritableLocked(ctx, false, 0); s != StatusOK {
			return nil, s
		}
	}
	return f.writable, StatusOK
}

func (f *copyOnWriteCASFile) Link() Status {
	f.lock.Lock()
	defer f.lock.Unlock()

	if f.linkCount == 0 {
		return StatusErrStale
	}
	if f.writable != nil {
		if s := f.writable.Link(); s != StatusOK {
			return s
		}
	}
	f.linkCount++
	return StatusOK
}

func (f *copyOnWriteCASFile) Unlink() {
	f.lock.Lock()
	defer f.lock.Unlock()

	if f.linkCount == 0 {
		panic("Attempted to unlink file with link count zero")
	}
	f.linkCount--
	if f.writable != nil {
		f.writable.Unlink()
	}
	if f.linkCount == 0 {
		f.initial.Unlink()
	}
}

// getInitialAttributesLocked gets the attributes of a file that is
// still backed by the CAS. The file can be written, and its
// permissions can be changed, even though that does not hold for the
// underlying file.
func (f *copyOnWriteCASFile) getInitialAttributesLocked(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	f.initial.VirtualGetAttributes(ctx, requested, attributes)
	permissions := PermissionsRead | PermissionsWrite
	if f.isExecutable {
		permissions |= PermissionsExecute
	}
	attributes.SetPermissions(permissions)
	attributes.SetChangeID(attributes.GetChangeID() + f.changeIDOffset)
}

// fixCopyOnWriteWritableAttributes adjusts the attributes of a file
// that has been made writable, as returned by the file that holds its
// contents.
func fixCopyOnWriteWritableAttributes(requested AttributesMask, attributes *Attributes, changeIDOffset uint64) {
	if requested&AttributesMaskChangeID != 0 {
		attributes.SetChangeID(attributes.GetChangeID() + changeIDOffset)
	}
}

func (f *copyOnWriteCASFile) VirtualGetAttributes(ctx context.Context, requested AttributesMask, attributes *Attributes) {
	f.lock.RLock()
	if f.writable == nil {
		defer f.lock.RUnlock()
		f.getInitialAttributesLocked(ctx, requested, attributes)
		return
	}
	writable, changeIDOffset := f.writable, f.changeIDOffset
	f.lock.RUnlock()

	writable.VirtualGetAttributes(ctx, requested, attributes)
	fixCopyOnWriteWritableAttributes(requested, attributes, changeIDOffset)
}

func (f *copyOnWriteCASFile) VirtualSetAttributes(ctx context.Context, in *Attributes, requested AttributesMask, out *Attributes) Status {
	f.lock.Lock()
	if f.writable == nil {
		defer f.lock.Unlock()

		// Like any other file, files backed by the CAS don't
		// track ownership.
		if _, ok := in.GetOwnerUserID(); ok {
			return StatusErrPerm
		}
		if _, ok := in.GetOwnerGroupID(); ok {
			return StatusErrPerm
		}

		sizeBytes, hasSizeBytes := in.GetSizeBytes()
		if !hasSizeBytes {
			// A change that does not affect the contents
			// of the file.
			if permissions, ok := in.GetPermissions(); ok {
				f.permissionsSet = true
				if isExecutable := permissions&PermissionsExecute != 0; f.isExecutable != isExecutable {
					f.isExecutable = isExecutable
					f.changeIDOffset++
				}
			}
			f.getInitialAttributesLocked(ctx, requested, out)
			return StatusOK
		}

		// Apply the change before anything else gets to see
		// the file that was made writable, so that the change
		// cannot undo a write that follows it.
		if s := f.makeWritableLocked(ctx, sizeBytes == 0, 0); s != StatusOK {
			return s
		}
		if s := f.writable.VirtualSetAttributes(ctx, in, requested, out); s != StatusOK {
			return s
		}
		fixCopyOnWriteWritableAttributes(requested, out, f.changeIDOffset)
		return StatusOK
	}
	writable, changeIDOffset := f.writable, f.changeIDOffset
	f.lock.Unlock()

	if s := writable.VirtualSetAttributes(ctx, in, requested, out); s != StatusOK {
		return s
	}
	fixCopyOnWriteWritableAttributes(requested, out, changeIDOffset)
	return StatusOK
}

func (f *copyOnWriteCASFile) VirtualOpenSelf(ctx context.Context, shareAccess ShareMask, options *OpenExistingOptions, requested AttributesMask, attributes *Attributes) Status {
	f.lock.Lock()
	if f.writable == nil {
		defer f.lock.Unlock()
		if shareAccess&ShareMaskWrite == 0 && !options.Truncate {
			if s := f.initial.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
				return s
			}
			if shareAccess&ShareMaskRead != 0 {
				f.readersCount++
			}
			f.getInitialAttributesLocked(ctx, requested, attributes)
			return StatusOK
		}

		// The new file is created truncated and opened, so
		// there is no need to open it once more.
		if s := f.makeWritableLocked(ctx, options.Truncate, shareAccess); s != StatusOK {
			return s
		}
		f.writable.VirtualGetAttributes(ctx, requested, attributes)
		fixCopyOnWriteWritableAttributes(requested, attributes, f.changeIDOffset)
		return StatusOK
	}
	writable, changeIDOffset := f.writable, f.changeIDOffset
	f.lock.Unlock()

	if s := writable.VirtualOpenSelf(ctx, shareAccess, options, requested, attributes); s != StatusOK {
		return s
	}
	fixCopyOnWriteWritableAttributes(requested, attributes, changeIDOffset)
	return StatusOK
}

func (f *copyOnWriteCASFile) VirtualClose(shareAccess ShareMask) {
	f.lock.Lock()
	if f.writable == nil {
		defer f.lock.Unlock()
		if shareAccess&ShareMaskRead != 0 {
			if f.readersCount == 0 {
				panic("Invalid readers count")
			}
			f.readersCount--
		}
		f.initial.VirtualClose(shareAccess)
		return
	}
	writable := f.writable
	f.lock.Unlock()

	writable.VirtualClose(shareAccess)
}

func (f *copyOnWriteCASFile) VirtualRead(ctx context.Context, buf []byte, off uint64) (int, bool, Status) {
	if f.readMonitor != nil {
		f.readMonitorOnce.Do(f.readMonitor)
	}
	current, _ := f.getCurrent()
	return current.VirtualRead(ctx, buf, off)
}

func (f *copyOnWriteCASFile) VirtualWrite(ctx context.Context, buf []byte, off uint64) (int, Status) {
	writable, s := f.getWritable(ctx)
	if s != StatusOK {
		return 0, s
	}
	return writable.VirtualWrite(ctx, buf, off)
}

func (f *copyOnWriteCASFile) VirtualAllocate(ctx context.Context, off, size uint64) Status {
	writable, s := f.getWritable(ctx)
	if s != StatusOK {
		return s
	}
	return writable.VirtualAllocate(ctx, off, size)
}

func (f *copyOnWriteCASFile) VirtualSeek(ctx context.Context, offset uint64, regionType filesystem.RegionType) (*uint64, Status) {
	current, _ := f.getCurrent()
	return current.VirtualSeek(ctx, offset, regionType)
}

func (f *copyOnWriteCASFile) VirtualOpenNamedAttributes(ctx context.Context, createDirectory bool, requested AttributesMask, attributes *Attributes) (Directory, Status) {
	current, _ := f.getCurrent()
	return current.VirtualOpenNamedAttributes(ctx, createDirectory, requested, attributes)
}

func (f *copyOnWriteCASFile) VirtualApply(data any) bool {
	switch p := data.(type) {
	case *ApplyImmutableInput:
		// Even before the first write, future reads can observe changes.
		return false
	case *ApplyGetInitialCASFile:
		p.Digest = f.digest
		p.IsExecutable = f.initialIsExecutable
		f.lock.RLock()
		p.Modified = f.writable != nil || f.permissionsSet
		f.lock.RUnlock()
		return true
	}
	// Once the file is writable, its contents are no longer known
	// to be those of the object in the CAS. Operations such as
	// ApplyUploadFile are therefore answered by the writable file,
	// which computes the digest of what it holds.
	current, _ := f.getCurrent()
	return current.VirtualApply(data)
}

// casHoleSource is a HoleSource that provides the contents of an
// object stored in the Content Addressable Storage. It is used to give
// files that have been made writable their original contents, without
// copying them.
//
// Calls are serialized by the file that owns the HoleSource.
type casHoleSource struct {
	factory *copyOnWriteCASFileFactory
	digest  digest.Digest
	// The size of the object, or the smallest size the file has
	// been truncated to. Data past this offset consists of null
	// bytes, even if the file is grown afterwards.
	sizeBytes int64
}

func (*casHoleSource) Close() error {
	return nil
}

func (hs *casHoleSource) Truncate(sizeBytes int64) error {
	if hs.sizeBytes > sizeBytes {
		hs.sizeBytes = sizeBytes
	}
	return nil
}

func (hs *casHoleSource) ReadAt(p []byte, off int64) (int, error) {
	nObject := 0
	if off < hs.sizeBytes {
		nObject = len(p)
		if remaining := hs.sizeBytes - off; int64(nObject) > remaining {
			nObject = int(remaining)
		}
		cff := hs.factory
		params, err := cff.readInfo.CDCParametersFetcher.FetchCDCParameters(cff.context, hs.digest.GetInstanceName())
		if err != nil {
			return 0, err
		}
		if n, err := cas.ReadBlobAt(cff.context, cff.readInfo.ChunkBytesReader, cff.readInfo.ChunkMappingFetcher, params, hs.digest, p[:nObject], off); n != nObject {
			if err == nil || err == io.EOF {
				err = status.Errorf(codes.Internal, "Read returned %d bytes, while %d bytes were expected", n, nObject)
			}
			return 0, util.StatusWrapf(err, "Failed to read from %s at offset %d", hs.digest, off)
		}
	}
	clear(p[nObject:])
	return len(p), nil
}

func (hs *casHoleSource) GetNextRegionOffset(off int64, regionType filesystem.RegionType) (int64, error) {
	switch regionType {
	case filesystem.Data:
		if off >= hs.sizeBytes {
			return 0, io.EOF
		}
		return off, nil
	case filesystem.Hole:
		if off >= hs.sizeBytes {
			return off, nil
		}
		return hs.sizeBytes, nil
	default:
		panic("Unknown region type")
	}
}
