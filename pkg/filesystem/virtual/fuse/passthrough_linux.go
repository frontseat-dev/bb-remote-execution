package fuse

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"syscall"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type backingServer interface {
	RegisterBackingFd(*fuse.BackingMap) (int32, syscall.Errno)
	UnregisterBackingFd(int32) syscall.Errno
}

// Concurrent opens of one FUSE inode must use the same backing ID,
// including when the first open chose the ordinary read path.
type inputMount struct {
	cache    *InputCache
	server   backingServer
	mu       sync.Mutex
	disabled bool
	refs     map[uint64]*inputRef
}
type inputRef struct {
	id    int32
	count int
	file  *backingFile
}

// Enable attaches the cache after the FUSE handshake and before Serve.
func (c *InputCache) Enable(raw RawFileSystem, server *fuse.Server) {
	if server.KernelSettings().Flags64()&fuse.CAP_PASSTHROUGH == 0 {
		log.Print("Kernel lacks FUSE passthrough. Using ordinary reads")
		return
	}
	raw.(*simpleRawFileSystem).inputs = &inputMount{cache: c, server: server, refs: make(map[uint64]*inputRef)}
}

func (ref *inputRef) open(out *fuse.OpenOut) {
	ref.count++
	// The handle marks a tracked open even when the cache was full.
	out.Fh = 1
	out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	if ref.file != nil {
		out.BackingID = ref.id
		out.OpenFlags = fuse.FOPEN_PASSTHROUGH
	}
}

func (m *inputMount) open(ctx context.Context, node uint64, i virtual.Leaf, out *fuse.OpenOut) fuse.Status {
	var p virtual.ApplyImmutableInput
	if !i.VirtualApply(&p) {
		return fuse.OK
	}
	m.mu.Lock()
	if ref := m.refs[node]; ref != nil {
		ref.open(out)
		m.mu.Unlock()
		return fuse.OK
	}
	disabled := m.disabled
	m.mu.Unlock()
	if disabled {
		return fuse.OK
	}

	file, err := m.cache.acquire(ctx, p.Digest, func(ctx context.Context, b []byte, off uint64) (int, error) {
		n, _, s := i.VirtualRead(ctx, b, off)
		if s != virtual.StatusOK {
			return 0, syscall.EIO
		}
		return n, nil
	})
	if errors.Is(err, context.Canceled) {
		return fuse.Status(syscall.EINTR)
	}
	if err != nil && !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EDQUOT) {
		log.Printf("Failed to cache input %s: %v", p.Digest, err)
		return fuse.EIO
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ref := m.refs[node]
	if ref == nil {
		ref = &inputRef{}
		if file != nil && !m.disabled {
			f, err := file.open(os.O_RDONLY)
			if err != nil {
				file.release()
				return fuse.EIO
			}
			id, errno := m.server.RegisterBackingFd(&fuse.BackingMap{Fd: int32(f.Fd())})
			f.Close()
			if errno == 0 {
				ref.id = id
				ref.file = file
				file = nil
			} else {
				m.disabled = true
				log.Printf("FUSE backing registration failed: %v. Using ordinary reads", errno)
			}
		}
		m.refs[node] = ref
	}
	if file != nil {
		file.release()
	}
	ref.open(out)
	return fuse.OK
}

func (m *inputMount) release(node uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ref := m.refs[node]
	ref.count--
	if ref.count == 0 {
		if ref.file != nil {
			if e := m.server.UnregisterBackingFd(ref.id); e != 0 {
				// Stop registering new files. The kernel may still hold the
				// descriptor, so keep the file charged until shutdown.
				m.disabled = true
				log.Printf("Failed to unregister FUSE backing: %v", e)
			} else {
				ref.file.release()
			}
		}
		delete(m.refs, node)
	}
}
