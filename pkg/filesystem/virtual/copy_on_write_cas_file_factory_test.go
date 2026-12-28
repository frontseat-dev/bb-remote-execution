package virtual_test

import (
	"context"
	"fmt"
	"io"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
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

	"go.uber.org/mock/gomock"
)

// copyOnWriteTestBlockDevice is a block device that is held in memory.
type copyOnWriteTestBlockDevice struct {
	lock sync.Mutex
	data []byte
}

func (bd *copyOnWriteTestBlockDevice) ReadAt(p []byte, off int64) (int, error) {
	bd.lock.Lock()
	defer bd.lock.Unlock()
	return copy(p, bd.data[off:]), nil
}

func (bd *copyOnWriteTestBlockDevice) WriteAt(p []byte, off int64) (int, error) {
	bd.lock.Lock()
	defer bd.lock.Unlock()
	return copy(bd.data[off:], p), nil
}

func (*copyOnWriteTestBlockDevice) Sync() error  { return nil }
func (*copyOnWriteTestBlockDevice) Close() error { return nil }

const (
	copyOnWriteTestSectorSizeBytes = 16
	copyOnWriteTestSectorCount     = 1024

	// Spans multiple sectors, and does not end at a sector boundary.
	copyOnWriteTestContents = "Hello, world: these are the original contents!"
)

// copyOnWriteTest is an environment in which files that are backed by
// the Content Addressable Storage can be written, as bb_worker would
// set it up for a single action: a file pool with a quota, backed by a
// block device, and a Content Addressable Storage.
type copyOnWriteTest struct {
	ctx              context.Context
	reader           *mock.MockReader[[]byte]
	uploader         *mock.MockBlobUploader
	errorLogger      *mock.MockErrorLogger
	digestFunction   digest.Function
	maximumFileCount uint64
	maximumTotalSize uint64
	filePool         pool.FilePool
	fileAllocator    virtual.FileAllocator
	handleAllocator  virtual.StatefulHandleAllocator
	casFileFactory   virtual.CASFileFactory
}

func newCopyOnWriteTest(t *testing.T, maximumFileCount, maximumTotalSize uint64) *copyOnWriteTest {
	return newCopyOnWriteTestWithHandleAllocator(t, maximumFileCount, maximumTotalSize, virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator))
}

// copyOnWriteTestHandleAllocators are the handle allocators of the
// protocols through which bb_worker exposes its file system on UNIX.
// They differ in how they keep track of links and file handles.
var copyOnWriteTestHandleAllocators = map[string]func() virtual.StatefulHandleAllocator{
	"FUSE": func() virtual.StatefulHandleAllocator {
		return virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
	},
	"NFSv4": func() virtual.StatefulHandleAllocator {
		return virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	},
}

func newCopyOnWriteTestWithHandleAllocator(t *testing.T, maximumFileCount, maximumTotalSize uint64, handleAllocator virtual.StatefulHandleAllocator) *copyOnWriteTest {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	e := &copyOnWriteTest{
		ctx:    ctx,
		reader: mock.NewMockReader[[]byte](ctrl), uploader: mock.NewMockBlobUploader(ctrl),
		errorLogger:      mock.NewMockErrorLogger(ctrl),
		digestFunction:   digest.MustNewFunction("example", remoteexecution.DigestFunction_SHA256),
		maximumFileCount: maximumFileCount,
		maximumTotalSize: maximumTotalSize,
		handleAllocator:  handleAllocator,
	}
	e.filePool = pool.NewQuotaEnforcingFilePool(
		pool.NewBlockDeviceBackedFilePool(
			&copyOnWriteTestBlockDevice{data: make([]byte, copyOnWriteTestSectorSizeBytes*copyOnWriteTestSectorCount)},
			pool.NewBitmapSectorAllocator(copyOnWriteTestSectorCount),
			copyOnWriteTestSectorSizeBytes,
		),
		maximumFileCount,
		maximumTotalSize,
	)
	e.fileAllocator = virtual.NewPoolBackedFileAllocator(
		e.filePool,
		e.errorLogger,
		func(requested virtual.AttributesMask, attributes *virtual.Attributes) {},
		virtual.NoNamedAttributesFactory,
	)
	params := mock.NewMockCDCParametersFetcher(ctrl)
	params.EXPECT().FetchCDCParameters(gomock.Any(), gomock.Any()).Return(&remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 1 << 20, HorizonSizeBytes: 64}, nil).AnyTimes()
	info := cas.ReadInfo{ChunkBytesReader: e.reader, CDCParametersFetcher: params}
	e.casFileFactory = virtual.NewCopyOnWriteCASFileFactory(
		ctx,
		virtual.NewBlobAccessCASFileFactory(ctx, info, e.errorLogger),
		info,
		e.fileAllocator,
		e.handleAllocator,
		e.errorLogger,
	)
	return e
}

func (e *copyOnWriteTest) digestOf(contents string) digest.Digest {
	generator := e.digestFunction.NewGenerator(int64(len(contents)))
	generator.Write([]byte(contents))
	return generator.Sum()
}

// provide an object in the Content Addressable Storage, permitting it
// to be read any number of times.
func (e *copyOnWriteTest) provide(contents string) digest.Digest {
	blobDigest := e.digestOf(contents)
	e.reader.EXPECT().Read(gomock.Any(), blobDigest).Return([]byte(contents), nil).AnyTimes()
	return blobDigest
}

func (e *copyOnWriteTest) read(t *testing.T, leaf virtual.Leaf) string {
	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(e.ctx, virtual.AttributesMaskSizeBytes, &attributes)
	sizeBytes, ok := attributes.GetSizeBytes()
	require.True(t, ok)
	buf := make([]byte, sizeBytes+1)
	n, eof, s := leaf.VirtualRead(e.ctx, buf, 0)
	require.Equal(t, virtual.StatusOK, s)
	require.True(t, eof)
	require.Equal(t, int(sizeBytes), n)
	return string(buf[:n])
}

func (e *copyOnWriteTest) open(t *testing.T, leaf virtual.Leaf, shareAccess virtual.ShareMask, truncate bool) {
	require.Equal(t, virtual.StatusOK, leaf.VirtualOpenSelf(e.ctx, shareAccess, &virtual.OpenExistingOptions{Truncate: truncate}, 0, &virtual.Attributes{}))
}

func (e *copyOnWriteTest) write(t *testing.T, leaf virtual.Leaf, data string, off uint64) {
	n, s := leaf.VirtualWrite(e.ctx, []byte(data), off)
	require.Equal(t, virtual.StatusOK, s)
	require.Equal(t, len(data), n)
}

// upload a file as an output of an action. If uploadedContents is set,
// the file must be written into the Content Addressable Storage with
// exactly those contents. If not, nothing may be written.
func (e *copyOnWriteTest) upload(t *testing.T, leaf virtual.Leaf, uploadedContents *string) digest.Digest {
	if uploadedContents != nil {
		e.uploader.EXPECT().UploadBlob(gomock.Any(), e.digestFunction, gomock.Any()).DoAndReturn(e.checkUpload(t, uploadedContents))
	}
	p := virtual.ApplyUploadFile{
		Context:        e.ctx,
		BlobUploader:   e.uploader,
		DigestFunction: e.digestFunction,
	}
	require.True(t, leaf.VirtualApply(&p))
	require.NoError(t, p.Err)
	return p.Digest
}

func (e *copyOnWriteTest) permissions(t *testing.T, leaf virtual.Leaf) virtual.Permissions {
	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(e.ctx, virtual.AttributesMaskPermissions, &attributes)
	permissions, ok := attributes.GetPermissions()
	require.True(t, ok)
	return permissions
}

// requireNothingAllocated checks that the file pool holds no files,
// meaning that every file that was made writable has been released.
func (e *copyOnWriteTest) requireNothingAllocated(t *testing.T) {
	files := make([]interface{ Close() error }, 0, e.maximumFileCount)
	for i := uint64(0); i < e.maximumFileCount; i++ {
		size := uint64(0)
		if i == 0 {
			size = e.maximumTotalSize
		}
		f, err := e.filePool.NewFile(pool.ZeroHoleSource, size)
		require.NoError(t, err)
		files = append(files, f)
	}
	for _, f := range files {
		require.NoError(t, f.Close())
	}
}

// newRoot creates a directory holding the provided files, as the input
// root of an action.
func (e *copyOnWriteTest) newRoot(t *testing.T, files map[string]virtual.LinkableLeaf) virtual.PrepopulatedDirectory {
	root := virtual.NewInMemoryPrepopulatedDirectory(
		virtual.NewHandleAllocatingFileAllocator(e.fileAllocator, e.handleAllocator),
		virtual.NewHandleAllocatingSymlinkFactory(
			virtual.NewBaseSymlinkFactory(func(requested virtual.AttributesMask, attributes *virtual.Attributes) {}),
			e.handleAllocator.New(),
			path.UNIXFormat,
		),
		e.errorLogger,
		e.handleAllocator,
		sort.Sort,
		func(string) bool { return false },
		clock.SystemClock,
		virtual.CaseSensitiveComponentNormalizer,
		func(requested virtual.AttributesMask, attributes *virtual.Attributes) {},
		virtual.NoNamedAttributesFactory,
	)
	children := map[path.Component]virtual.InitialChild{}
	for name, leaf := range files {
		children[path.MustNewComponent(name)] = virtual.InitialChild{}.FromLeaf(leaf)
	}
	require.NoError(t, root.CreateChildren(children, false))
	return root
}

func TestCopyOnWriteCASFileOpen(t *testing.T) {
	// Every way of opening a file, against every state the file
	// may be in when that happens.
	for _, prior := range []string{"Fresh", "OpenedForReading", "Written"} {
		for _, shareAccess := range []virtual.ShareMask{
			virtual.ShareMaskRead,
			virtual.ShareMaskWrite,
			virtual.ShareMaskRead | virtual.ShareMaskWrite,
		} {
			for _, truncate := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/ShareAccess%d/Truncate%t", prior, shareAccess, truncate), func(t *testing.T) {
					e := newCopyOnWriteTest(t, 10, 1000)
					contents := copyOnWriteTestContents
					blobDigest := e.digestOf(contents)
					// The original contents may only be
					// read from the CAS if any of them
					// may still be needed.
					if !truncate || prior == "Written" {
						e.provide(contents)
					}
					leaf := e.casFileFactory.LookupFile(blobDigest, false, nil)
					require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite, e.permissions(t, leaf))

					isWritable := false
					switch prior {
					case "OpenedForReading":
						e.open(t, leaf, virtual.ShareMaskRead, false)
						defer leaf.VirtualClose(virtual.ShareMaskRead)
					case "Written":
						e.open(t, leaf, virtual.ShareMaskRead|virtual.ShareMaskWrite, false)
						e.write(t, leaf, "J", 0)
						leaf.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
						contents = "J" + contents[1:]
						isWritable = true
					}

					e.open(t, leaf, shareAccess, truncate)
					if truncate {
						contents = ""
					}
					if truncate || shareAccess&virtual.ShareMaskWrite != 0 {
						isWritable = true
					}
					require.Equal(t, contents, e.read(t, leaf))
					require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite, e.permissions(t, leaf))

					if shareAccess&virtual.ShareMaskWrite != 0 {
						// A write in the middle of a
						// sector, leaving the rest as is.
						e.write(t, leaf, "XY", 19)
						if truncate {
							contents = strings.Repeat("\x00", 19) + "XY"
						} else {
							contents = contents[:19] + "XY" + contents[21:]
						}
						require.Equal(t, contents, e.read(t, leaf))
					}
					leaf.VirtualClose(shareAccess)

					// A file that was never made writable
					// still is the object in the CAS. One
					// that was has its digest computed from
					// what it holds, even if that happens to
					// be what it started with.
					if isWritable {
						require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
					} else {
						require.Equal(t, blobDigest, e.upload(t, leaf, nil))
					}
				})
			}
		}
	}
}

func TestCopyOnWriteCASFileExecutable(t *testing.T) {
	e := newCopyOnWriteTest(t, 10, 1000)
	leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), true, nil)
	require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute, e.permissions(t, leaf))

	e.open(t, leaf, virtual.ShareMaskWrite, false)
	e.write(t, leaf, "#", 0)
	leaf.VirtualClose(virtual.ShareMaskWrite)
	require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute, e.permissions(t, leaf))
}

func TestCopyOnWriteCASFileSetAttributes(t *testing.T) {
	t.Run("ShrinkAndGrow", func(t *testing.T) {
		// Data that was truncated away must not reappear when
		// the file is grown again.
		e := newCopyOnWriteTest(t, 10, 1000)
		leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)

		var out virtual.Attributes
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetSizeBytes(20), virtual.AttributesMaskSizeBytes, &out))
		sizeBytes, ok := out.GetSizeBytes()
		require.True(t, ok)
		require.Equal(t, uint64(20), sizeBytes)
		require.Equal(t, copyOnWriteTestContents[:20], e.read(t, leaf))

		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetSizeBytes(40), 0, &virtual.Attributes{}))
		contents := copyOnWriteTestContents[:20] + string(make([]byte, 20))
		require.Equal(t, contents, e.read(t, leaf))
		require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
	})

	t.Run("TruncateToZero", func(t *testing.T) {
		// Nothing needs to be read from the CAS.
		e := newCopyOnWriteTest(t, 10, 1000)
		leaf := e.casFileFactory.LookupFile(e.digestOf(copyOnWriteTestContents), false, nil)
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetSizeBytes(0), 0, &virtual.Attributes{}))
		contents := ""
		require.Equal(t, contents, e.read(t, leaf))
		require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
	})

	t.Run("Permissions", func(t *testing.T) {
		// Changing permissions does not make the file writable,
		// and the file remains reported as being writable.
		e := newCopyOnWriteTest(t, 10, 1000)
		blobDigest := e.digestOf(copyOnWriteTestContents)
		leaf := e.casFileFactory.LookupFile(blobDigest, false, nil)
		var out virtual.Attributes
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead), virtual.AttributesMaskPermissions, &out))
		permissions, ok := out.GetPermissions()
		require.True(t, ok)
		require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite, permissions)
		require.Equal(t, blobDigest, e.upload(t, leaf, nil))
		e.requireNothingAllocated(t)
	})

	t.Run("ExecutableBeforeWrite", func(t *testing.T) {
		// A change of the executable bit is kept, also if it
		// is made before the file is written, and does not by
		// itself make the file writable.
		e := newCopyOnWriteTest(t, 10, 1000)
		blobDigest := e.provide(copyOnWriteTestContents)
		leaf := e.casFileFactory.LookupFile(blobDigest, false, nil)
		require.False(t, leaf.VirtualApply(&virtual.ApplyImmutableInput{}))
		var before, after virtual.Attributes
		leaf.VirtualGetAttributes(e.ctx, virtual.AttributesMaskChangeID, &before)
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsExecute), virtual.AttributesMaskChangeID, &after))
		require.Less(t, before.GetChangeID(), after.GetChangeID())
		require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute, e.permissions(t, leaf))
		require.Equal(t, blobDigest, e.upload(t, leaf, nil))
		e.requireNothingAllocated(t)

		e.open(t, leaf, virtual.ShareMaskWrite, false)
		e.write(t, leaf, "J", 0)
		leaf.VirtualClose(virtual.ShareMaskWrite)
		require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute, e.permissions(t, leaf))

		// What the input root provided is unaffected.
		p := virtual.ApplyGetInitialCASFile{}
		require.True(t, leaf.VirtualApply(&p))
		require.Equal(t, blobDigest, p.Digest)
		require.False(t, p.IsExecutable)
	})

	t.Run("TruncateThenWrite", func(t *testing.T) {
		// The truncation that makes a file writable must not
		// undo a write that follows it.
		for i := 0; i < 200; i++ {
			e := newCopyOnWriteTest(t, 10, 1000)
			leaf := e.casFileFactory.LookupFile(e.digestOf(copyOnWriteTestContents), false, nil)
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				if s := leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetSizeBytes(0), 0, &virtual.Attributes{}); s != virtual.StatusOK {
					t.Errorf("Failed to truncate: %v", s)
				}
			}()
			go func() {
				defer wg.Done()
				for {
					var attributes virtual.Attributes
					leaf.VirtualGetAttributes(e.ctx, virtual.AttributesMaskSizeBytes, &attributes)
					if sizeBytes, _ := attributes.GetSizeBytes(); sizeBytes == 0 {
						break
					}
					runtime.Gosched()
				}
				if _, s := leaf.VirtualWrite(e.ctx, []byte("X"), 0); s != virtual.StatusOK {
					t.Errorf("Failed to write: %v", s)
				}
			}()
			wg.Wait()
			require.Equal(t, "X", e.read(t, leaf))
		}
	})

	t.Run("Ownership", func(t *testing.T) {
		// Refused, without making the file writable.
		e := newCopyOnWriteTest(t, 10, 1000)
		blobDigest := e.digestOf(copyOnWriteTestContents)
		leaf := e.casFileFactory.LookupFile(blobDigest, false, nil)
		require.Equal(t, virtual.StatusErrPerm, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetOwnerUserID(1).SetSizeBytes(0), 0, &virtual.Attributes{}))
		require.Equal(t, blobDigest, e.upload(t, leaf, nil))
		e.requireNothingAllocated(t)
	})
}

func TestCopyOnWriteCASFileWriteWithoutOpen(t *testing.T) {
	// NFSv4 permits writes without the file being opened.
	e := newCopyOnWriteTest(t, 10, 1000)
	leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
	e.write(t, leaf, "J", 0)
	contents := "J" + copyOnWriteTestContents[1:]
	require.Equal(t, contents, e.read(t, leaf))
	require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
}

func TestCopyOnWriteCASFileIdenticalFiles(t *testing.T) {
	// Two files in an input root that have the same contents are
	// two files. Writing one must not affect the other.
	e := newCopyOnWriteTest(t, 10, 1000)
	blobDigest := e.provide(copyOnWriteTestContents)
	root := e.newRoot(t, map[string]virtual.LinkableLeaf{
		"a": e.casFileFactory.LookupFile(blobDigest, false, nil),
		"b": e.casFileFactory.LookupFile(blobDigest, false, nil),
	})

	lookup := func(name string) (virtual.Leaf, uint64, uint32) {
		var attributes virtual.Attributes
		child, s := root.VirtualLookup(e.ctx, path.MustNewComponent(name), virtual.AttributesMaskInodeNumber|virtual.AttributesMaskLinkCount, &attributes)
		require.Equal(t, virtual.StatusOK, s)
		_, leaf := child.GetPair()
		require.NotNil(t, leaf)
		return leaf, attributes.GetInodeNumber(), attributes.GetLinkCount()
	}
	a, aInodeNumber, aLinkCount := lookup("a")
	b, bInodeNumber, bLinkCount := lookup("b")
	require.NotEqual(t, aInodeNumber, bInodeNumber)
	require.Equal(t, uint32(1), aLinkCount)
	require.Equal(t, uint32(1), bLinkCount)

	e.open(t, a, virtual.ShareMaskWrite, false)
	e.write(t, a, "J", 0)
	a.VirtualClose(virtual.ShareMaskWrite)

	contents := "J" + copyOnWriteTestContents[1:]
	require.Equal(t, contents, e.read(t, a))
	require.Equal(t, copyOnWriteTestContents, e.read(t, b))
	require.Equal(t, e.digestOf(contents), e.upload(t, a, &contents))
	require.Equal(t, blobDigest, e.upload(t, b, nil))

	// Writing a file does not change its identity.
	_, aInodeNumberAfter, _ := lookup("a")
	require.Equal(t, aInodeNumber, aInodeNumberAfter)
}

func TestCopyOnWriteCASFileHardLink(t *testing.T) {
	for name, newHandleAllocator := range copyOnWriteTestHandleAllocators {
		t.Run(name, func(t *testing.T) {
			// A hard link to a file in the input root refers to the same
			// file, whether it is made before or after the file is written.
			e := newCopyOnWriteTestWithHandleAllocator(t, 10, 1000, newHandleAllocator())
			root := e.newRoot(t, map[string]virtual.LinkableLeaf{
				"a": e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil),
			})
			child, err := root.LookupChild(path.MustNewComponent("a"))
			require.NoError(t, err)
			_, a := child.GetPair()

			_, s := root.VirtualLink(e.ctx, path.MustNewComponent("before"), a, 0, &virtual.Attributes{})
			require.Equal(t, virtual.StatusOK, s)
			e.open(t, a, virtual.ShareMaskWrite, false)
			e.write(t, a, "J", 0)
			a.VirtualClose(virtual.ShareMaskWrite)
			_, s = root.VirtualLink(e.ctx, path.MustNewComponent("after"), a, 0, &virtual.Attributes{})
			require.Equal(t, virtual.StatusOK, s)

			var attributes virtual.Attributes
			a.VirtualGetAttributes(e.ctx, virtual.AttributesMaskLinkCount, &attributes)
			require.Equal(t, uint32(3), attributes.GetLinkCount())

			// The file remains to exist for as long as one link is left.
			contents := "J" + copyOnWriteTestContents[1:]
			for _, name := range []string{"a", "before"} {
				_, s := root.VirtualRemove(e.ctx, path.MustNewComponent(name), false, true)
				require.Equal(t, virtual.StatusOK, s)
			}
			child, err = root.LookupChild(path.MustNewComponent("after"))
			require.NoError(t, err)
			_, after := child.GetPair()
			require.Equal(t, contents, e.read(t, after))

			_, s = root.VirtualRemove(e.ctx, path.MustNewComponent("after"), false, true)
			require.Equal(t, virtual.StatusOK, s)
			e.requireNothingAllocated(t)
		})
	}
}

func TestCopyOnWriteCASFileRemoved(t *testing.T) {
	for name, newHandleAllocator := range copyOnWriteTestHandleAllocators {
		t.Run(name, func(t *testing.T) {
			t.Run("StillOpened", func(t *testing.T) {
				// A file that was removed while being opened can still
				// be written through what has it open, and is released
				// once closed.
				e := newCopyOnWriteTestWithHandleAllocator(t, 10, 1000, newHandleAllocator())
				leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
				e.open(t, leaf, virtual.ShareMaskRead, false)
				leaf.Unlink()

				e.open(t, leaf, virtual.ShareMaskWrite, false)
				e.write(t, leaf, "J", 0)
				require.Equal(t, "J"+copyOnWriteTestContents[1:], e.read(t, leaf))
				leaf.VirtualClose(virtual.ShareMaskWrite)
				require.Equal(t, "J"+copyOnWriteTestContents[1:], e.read(t, leaf))
				leaf.VirtualClose(virtual.ShareMaskRead)
				e.requireNothingAllocated(t)
				require.Equal(t, virtual.StatusErrStale, leaf.Link())
			})

			t.Run("NotOpened", func(t *testing.T) {
				e := newCopyOnWriteTestWithHandleAllocator(t, 10, 1000, newHandleAllocator())
				leaf := e.casFileFactory.LookupFile(e.digestOf(copyOnWriteTestContents), false, nil)
				leaf.Unlink()
				require.Equal(t, virtual.StatusErrStale, leaf.VirtualOpenSelf(e.ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}))
				e.requireNothingAllocated(t)
			})

			t.Run("Written", func(t *testing.T) {
				// What a file that was written holds is released when
				// it is removed and closed.
				e := newCopyOnWriteTestWithHandleAllocator(t, 10, 1000, newHandleAllocator())
				leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
				e.open(t, leaf, virtual.ShareMaskRead, false)
				e.open(t, leaf, virtual.ShareMaskRead|virtual.ShareMaskWrite, false)
				e.write(t, leaf, "J", 0)
				leaf.Unlink()
				leaf.VirtualClose(virtual.ShareMaskRead)
				leaf.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
				e.requireNothingAllocated(t)
			})
		})
	}
}

func TestCopyOnWriteCASFileQuota(t *testing.T) {
	t.Run("Size", func(t *testing.T) {
		// The original contents of a file count against the
		// quota once the file is made writable. Running out of
		// quota is not a matter of permissions: it is reported
		// as a write to any other file that runs out of quota
		// is, failing the action with its cause.
		e := newCopyOnWriteTest(t, 10, 10)
		blobDigest := e.provide(copyOnWriteTestContents)
		leaf := e.casFileFactory.LookupFile(blobDigest, false, nil)

		e.errorLogger.EXPECT().Log(gomock.Any()).Do(func(err error) {
			require.ErrorContains(t, err, "Failed to make file with digest")
			require.ErrorContains(t, err, "File size quota reached")
		})
		require.Equal(t, virtual.StatusErrIO, leaf.VirtualOpenSelf(e.ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}))

		// The file is left as it was, and nothing is held.
		e.open(t, leaf, virtual.ShareMaskRead, false)
		require.Equal(t, copyOnWriteTestContents, e.read(t, leaf))
		leaf.VirtualClose(virtual.ShareMaskRead)
		require.Equal(t, blobDigest, e.upload(t, leaf, nil))
		e.requireNothingAllocated(t)

		// A file that is truncated takes up no space, until it
		// is written.
		e.open(t, leaf, virtual.ShareMaskWrite, true)
		e.write(t, leaf, "0123456789", 0)
		e.errorLogger.EXPECT().Log(gomock.Any()).Do(func(err error) {
			require.ErrorContains(t, err, "File size quota reached")
		})
		_, s := leaf.VirtualWrite(e.ctx, []byte("!"), 10)
		require.Equal(t, virtual.StatusErrIO, s)
		leaf.VirtualClose(virtual.ShareMaskWrite)
		leaf.Unlink()
		e.requireNothingAllocated(t)
	})

	t.Run("FileCount", func(t *testing.T) {
		e := newCopyOnWriteTest(t, 1, 1000)
		blobDigest := e.provide(copyOnWriteTestContents)
		first := e.casFileFactory.LookupFile(blobDigest, false, nil)
		second := e.casFileFactory.LookupFile(blobDigest, false, nil)
		e.open(t, first, virtual.ShareMaskWrite, false)

		e.errorLogger.EXPECT().Log(gomock.Any()).Do(func(err error) {
			require.ErrorContains(t, err, "File count quota reached")
		})
		require.Equal(t, virtual.StatusErrIO, second.VirtualOpenSelf(e.ctx, virtual.ShareMaskWrite, &virtual.OpenExistingOptions{Truncate: true}, 0, &virtual.Attributes{}))
		require.Equal(t, copyOnWriteTestContents, e.read(t, second))

		first.VirtualClose(virtual.ShareMaskWrite)
		first.Unlink()
		e.requireNothingAllocated(t)
	})
}

func TestCopyOnWriteCASFileConcurrency(t *testing.T) {
	// Many opens of one file at once, some of which make the file
	// writable. No write may be lost, every close must be accounted
	// for, and the file must be made writable only once.
	e := newCopyOnWriteTest(t, 1, 1000)
	leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)

	const writers = 16
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if s := leaf.VirtualOpenSelf(e.ctx, virtual.ShareMaskRead|virtual.ShareMaskWrite, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}); s != virtual.StatusOK {
					t.Errorf("Failed to open for writing: %v", s)
					return
				}
				// Every writer has a byte of its own, which
				// must hold what it wrote last.
				written := byte('A' + i)
				if j == 49 {
					written = byte('a' + i)
				} else if j%2 == 1 {
					written = '?'
				}
				if n, s := leaf.VirtualWrite(e.ctx, []byte{written}, uint64(i)); s != virtual.StatusOK || n != 1 {
					t.Errorf("Failed to write: %v", s)
				}
				var read [1]byte
				if n, _, s := leaf.VirtualRead(e.ctx, read[:], uint64(i)); s != virtual.StatusOK || n != 1 || read[0] != written {
					t.Errorf("Read %#v after writing %#v: %v", read[0], written, s)
				}
				leaf.VirtualClose(virtual.ShareMaskRead | virtual.ShareMaskWrite)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if s := leaf.VirtualOpenSelf(e.ctx, virtual.ShareMaskRead, &virtual.OpenExistingOptions{}, 0, &virtual.Attributes{}); s != virtual.StatusOK {
					t.Errorf("Failed to open for reading: %v", s)
					return
				}
				var buf [len(copyOnWriteTestContents)]byte
				if n, _, s := leaf.VirtualRead(e.ctx, buf[:], 0); s != virtual.StatusOK || n != len(buf) {
					t.Errorf("Failed to read: %v", s)
				} else if string(buf[writers:]) != copyOnWriteTestContents[writers:] {
					t.Errorf("Read %#v", string(buf[:]))
				}
				var attributes virtual.Attributes
				leaf.VirtualGetAttributes(e.ctx, virtual.AttributesMaskPermissions|virtual.AttributesMaskSizeBytes, &attributes)
				leaf.VirtualClose(virtual.ShareMaskRead)
			}
		}()
	}
	wg.Wait()

	contents := "abcdefghijklmnop" + copyOnWriteTestContents[writers:]
	require.Equal(t, contents, e.read(t, leaf))
	require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
	leaf.Unlink()
	e.requireNothingAllocated(t)
}

func TestCopyOnWriteCASFileReadMonitor(t *testing.T) {
	// Reads are reported once, also if the file has been written.
	e := newCopyOnWriteTest(t, 10, 1000)
	count := 0
	leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, func() { count++ })
	e.open(t, leaf, virtual.ShareMaskWrite, false)
	e.write(t, leaf, "J", 0)
	leaf.VirtualClose(virtual.ShareMaskWrite)

	require.Zero(t, count)
	e.read(t, leaf)
	e.read(t, leaf)
	require.Equal(t, 1, count)
}

func TestCopyOnWriteCASFileInputRootAccessRecording(t *testing.T) {
	// What is recorded of a file of the input root is what the
	// input root provided, regardless of whether the name was
	// resolved before or after the action wrote the file. What the
	// action wrote is never recorded.
	e := newCopyOnWriteTest(t, 10, 1000)
	blobDigest := e.provide(copyOnWriteTestContents)
	root := e.newRoot(t, map[string]virtual.LinkableLeaf{
		"read-then-written":      e.casFileFactory.LookupFile(blobDigest, false, nil),
		"written-then-read":      e.casFileFactory.LookupFile(blobDigest, false, nil),
		"truncated-through-open": e.casFileFactory.LookupFile(blobDigest, false, nil),
		"tool":                   e.casFileFactory.LookupFile(blobDigest, true, nil),
		"untouched":              e.casFileFactory.LookupFile(blobDigest, false, nil),
	})
	recorder := virtual.NewInputRootAccessRecorder()
	require.NoError(t, root.RecordInputRootAccesses(recorder))

	lookup := func(name string) virtual.Leaf {
		_, leaf := inputRootAccessRecorderTestLookup(e.ctx, t, root, name).GetPair()
		require.NotNil(t, leaf)
		return leaf
	}
	overwrite := func(leaf virtual.Leaf) {
		e.open(t, leaf, virtual.ShareMaskWrite, true)
		e.write(t, leaf, "What the action wrote", 0)
		leaf.VirtualClose(virtual.ShareMaskWrite)
	}

	// Resolved, read, written and resolved once more.
	leaf := lookup("read-then-written")
	require.Equal(t, copyOnWriteTestContents, e.read(t, leaf))
	e.open(t, leaf, virtual.ShareMaskWrite, false)
	e.write(t, leaf, "J", 0)
	leaf.VirtualClose(virtual.ShareMaskWrite)
	lookup("read-then-written")

	// Written before the name is ever resolved through the
	// virtual file system.
	child, err := root.LookupChild(path.MustNewComponent("written-then-read"))
	require.NoError(t, err)
	_, linkableLeaf := child.GetPair()
	overwrite(linkableLeaf)
	require.Equal(t, "What the action wrote", e.read(t, lookup("written-then-read")))

	// Opened with truncation by name, as NFSv4 does.
	openedLeaf, _, _, s := root.VirtualOpenChild(e.ctx, path.MustNewComponent("truncated-through-open"), virtual.ShareMaskWrite, nil, &virtual.OpenExistingOptions{Truncate: true}, 0, &virtual.Attributes{})
	require.Equal(t, virtual.StatusOK, s)
	openedLeaf.VirtualClose(virtual.ShareMaskWrite)

	// Written, and made non-executable by the action.
	child, err = root.LookupChild(path.MustNewComponent("tool"))
	require.NoError(t, err)
	_, linkableLeaf = child.GetPair()
	overwrite(linkableLeaf)
	require.Equal(t, virtual.StatusOK, linkableLeaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite), 0, &virtual.Attributes{}))
	require.Equal(t, virtual.PermissionsRead|virtual.PermissionsWrite, e.permissions(t, lookup("tool")))

	testutil.RequireEqualProto(t, &inputrootaccess.Record{
		Lookups: []*inputrootaccess.Lookup{
			{Path: "read-then-written", Result: inputRootAccessRecorderTestFile(blobDigest, false)},
			{Path: "tool", Result: inputRootAccessRecorderTestFile(blobDigest, true)},
			{Path: "truncated-through-open", Result: inputRootAccessRecorderTestFile(blobDigest, false)},
			{Path: "written-then-read", Result: inputRootAccessRecorderTestFile(blobDigest, false)},
		},
	}, recorder.Finish())
}

func TestCopyOnWriteCASFileModified(t *testing.T) {
	modified := func(t *testing.T, leaf virtual.Leaf) bool {
		p := virtual.ApplyGetInitialCASFile{}
		require.True(t, leaf.VirtualApply(&p))
		return p.Modified
	}

	t.Run("Untouched", func(t *testing.T) {
		// Reading a file, and setting attributes other than
		// its size and permissions, leave it unmodified.
		e := newCopyOnWriteTest(t, 10, 1000)
		leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
		e.open(t, leaf, virtual.ShareMaskRead, false)
		require.Equal(t, copyOnWriteTestContents, e.read(t, leaf))
		leaf.VirtualClose(virtual.ShareMaskRead)
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetLastDataModificationTime(time.Unix(1000, 0)), 0, &virtual.Attributes{}))
		require.False(t, modified(t, leaf))
	})

	t.Run("OpenedForWriting", func(t *testing.T) {
		// Opening a file for writing is enough, even if
		// nothing is written.
		e := newCopyOnWriteTest(t, 10, 1000)
		leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
		e.open(t, leaf, virtual.ShareMaskWrite, false)
		leaf.VirtualClose(virtual.ShareMaskWrite)
		require.True(t, modified(t, leaf))
	})

	t.Run("WrittenWithTheSameContents", func(t *testing.T) {
		e := newCopyOnWriteTest(t, 10, 1000)
		leaf := e.casFileFactory.LookupFile(e.provide(copyOnWriteTestContents), false, nil)
		e.open(t, leaf, virtual.ShareMaskWrite, true)
		e.write(t, leaf, copyOnWriteTestContents, 0)
		leaf.VirtualClose(virtual.ShareMaskWrite)
		require.True(t, modified(t, leaf))
		contents := copyOnWriteTestContents
		require.Equal(t, e.digestOf(contents), e.upload(t, leaf, &contents))
	})

	t.Run("PermissionsSetAsTheyWere", func(t *testing.T) {
		// Setting permissions marks the file as modified, even
		// if they are the ones it had, without making it
		// writable.
		e := newCopyOnWriteTest(t, 10, 1000)
		blobDigest := e.digestOf(copyOnWriteTestContents)
		leaf := e.casFileFactory.LookupFile(blobDigest, true, nil)
		require.Equal(t, virtual.StatusOK, leaf.VirtualSetAttributes(e.ctx, (&virtual.Attributes{}).SetPermissions(virtual.PermissionsRead|virtual.PermissionsWrite|virtual.PermissionsExecute), 0, &virtual.Attributes{}))
		require.True(t, modified(t, leaf))
		require.Equal(t, blobDigest, e.upload(t, leaf, nil))
		e.requireNothingAllocated(t)
	})
}

func (e *copyOnWriteTest) checkUpload(t *testing.T, want *string) func(context.Context, digest.Function, filesystem.FileReader) (digest.Digest, error) {
	return func(_ context.Context, _ digest.Function, b filesystem.FileReader) (digest.Digest, error) {
		defer b.Close()
		size, err := b.Len()
		require.NoError(t, err)
		data := make([]byte, size)
		if size > 0 {
			n, err := io.ReadFull(io.NewSectionReader(b, 0, size), data)
			require.NoError(t, err)
			require.Equal(t, len(data), n)
		}
		if want != nil {
			require.Equal(t, *want, string(data))
		}
		return e.digestOf(string(data)), nil
	}
}
