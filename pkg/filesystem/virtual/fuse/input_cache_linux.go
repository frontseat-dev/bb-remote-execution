package fuse

import (
	"container/list"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/buildbarn/bb-storage/pkg/digest"

	"golang.org/x/sys/unix"
)

// An InputCache owns a private empty directory. Only idle files may be
// evicted. In-flight downloads and pinned files count against both limits.
type InputCache struct {
	lock     *os.File
	sequence uint64
	maxFiles int
	maxBytes int64
	mu       sync.Mutex
	files    map[digest.Digest]*backingFile
	used     int64
	idle     list.List
}

type backingFile struct {
	owner   *InputCache
	key     digest.Digest
	path    string
	pending chan struct{}
	pins    int
	idle    *list.Element
}

func newBackingCache(lock *os.File, files int, bytes int64) *InputCache {
	return &InputCache{lock: lock, maxFiles: files, maxBytes: bytes, files: make(map[digest.Digest]*backingFile)}
}

func (b *backingFile) release() {
	c := b.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	b.pins--
	if b.pins == 0 {
		b.idle = c.idle.PushBack(b)
	}
}

type readBacking func(context.Context, []byte, uint64) (int, error)

// A nil file without an error means to keep using the existing FUSE reader.
func (c *InputCache) acquire(ctx context.Context, d digest.Digest, read readBacking) (*backingFile, error) {
	size := d.GetSizeBytes()
	if size > c.maxBytes {
		return nil, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if b := c.files[d]; b != nil {
			if wait := b.pending; wait != nil {
				c.mu.Unlock()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-wait:
					continue
				}
			}
			if b.idle != nil {
				c.idle.Remove(b.idle)
				b.idle = nil
			}
			b.pins++
			c.mu.Unlock()
			return b, nil
		}
		for len(c.files) >= c.maxFiles || size > c.maxBytes-c.used {
			front := c.idle.Front()
			if front == nil {
				c.mu.Unlock()
				return nil, nil
			}
			victim := front.Value.(*backingFile)
			if e := unix.Unlinkat(int(c.lock.Fd()), victim.path, 0); e != nil && !os.IsNotExist(e) {
				c.mu.Unlock()
				return nil, e
			}
			c.idle.Remove(front)
			delete(c.files, victim.key)
			c.used -= victim.key.GetSizeBytes()
		}
		c.sequence++
		b := &backingFile{path: "blob-" + strconv.FormatUint(c.sequence, 10), owner: c, key: d, pending: make(chan struct{}), pins: 1}
		c.files[d] = b
		c.used += size
		c.mu.Unlock()
		e := b.fill(ctx, read)
		c.mu.Lock()
		close(b.pending)
		b.pending = nil
		if e != nil {
			delete(c.files, d)
			c.used -= size
			c.mu.Unlock()
			return nil, e
		}
		c.mu.Unlock()
		return b, nil
	}
}

var backingBuffers = sync.Pool{New: func() any { return make([]byte, 256<<10) }}

func (b *backingFile) open(flags int) (*os.File, error) {
	fd, err := unix.Openat(int(b.owner.lock.Fd()), b.path, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0400)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), b.path), nil
}

func (b *backingFile) fill(ctx context.Context, read readBacking) (err error) {
	f, err := b.open(unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL)
	if err != nil {
		return err
	}

	defer func() {
		if e := f.Close(); err == nil {
			err = e
		}
		if err != nil {
			if e := unix.Unlinkat(int(b.owner.lock.Fd()), b.path, 0); e != nil && !os.IsNotExist(e) {
				err = errors.Join(err, e)
				b.owner.mu.Lock()
				b.owner.maxFiles = 0
				b.owner.mu.Unlock()
			}
		}
	}()
	size := b.key.GetSizeBytes()
	h := b.key.GetDigestFunction().NewGenerator(size)
	buf := backingBuffers.Get().([]byte)
	defer backingBuffers.Put(buf)
	for off := int64(0); off < size; {
		if e := ctx.Err(); e != nil {
			return e
		}
		chunk := buf[:min(int64(len(buf)), size-off)]
		n, e := read(ctx, chunk, uint64(off))
		if e != nil {
			return e
		}
		if n <= 0 || n > len(chunk) {
			return io.ErrUnexpectedEOF
		}
		if _, e = f.Write(chunk[:n]); e != nil {
			return e
		}
		h.Write(chunk[:n])
		off += int64(n)
	}
	if h.Sum() != b.key {
		return errors.New("invalid backing file digest")
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	return nil
}

// NewInputCache recovers storage from the previous worker under an
// exclusive lock. The configured parent must be trusted and outside
// every build root. No persistent index or previous contents are trusted.
func NewInputCache(parent string, files int, bytes int64) (*InputCache, error) {
	if filepath.Clean(parent) != parent || !filepath.IsAbs(parent) || files <= 0 || bytes <= 0 {
		return nil, errors.New("expected an absolute cache directory and positive file and byte limits")
	}
	base, err := os.OpenFile(parent, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer base.Close()
	info, err := base.Stat()
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0022 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, errors.New("cache parent must be a worker-owned directory without group or other write access")
	}
	const dir = "bb-fuse-inputs"
	if err := unix.Mkdirat(int(base.Fd()), dir, 0700); err != nil && !os.IsExist(err) {
		return nil, err
	}
	fd, err := unix.Openat(int(base.Fd()), dir, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), filepath.Join(parent, dir))
	if err := recoverInputs(lock); err != nil {
		lock.Close()
		return nil, err
	}
	return newBackingCache(lock, files, bytes), nil
}

func recoverInputs(lock *os.File) error {
	info, err := lock.Stat()
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0077 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("cache child must be private to the worker")
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	for {
		entries, err := lock.ReadDir(512)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), "blob-") || !entry.Type().IsRegular() {
				return errors.New("unexpected entry in FUSE input cache")
			}
			if err := unix.Unlinkat(int(lock.Fd()), entry.Name(), 0); err != nil {
				return err
			}
		}
	}
}

func (c *InputCache) Close() error { return c.lock.Close() }
