package fuse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/digest"
)

func testCache(t *testing.T, count int, size int64) *InputCache {
	t.Helper()
	c, e := NewInputCache(t.TempDir(), count, size)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func key(s string) digest.Digest {
	g := digest.MustNewDigest("test", 1, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0).GetDigestFunction().NewGenerator(int64(len(s)))
	g.Write([]byte(s))
	return g.Sum()
}

func write(s string) func(context.Context, []byte, uint64) (int, error) {
	return func(_ context.Context, b []byte, off uint64) (int, error) { return copy(b, s[off:]), nil }
}

func TestLimits(t *testing.T) {
	c := testCache(t, 2, 3)
	get := func(s string) *backingFile {
		f, e := c.acquire(t.Context(), key(s), write(s))
		if e != nil {
			t.Fatal(e)
		}
		return f
	}
	a := get("abc")
	if a == nil || get("abcd") != nil || get("x") != nil {
		t.Fatal("bad reservation")
	}
	z := get("")
	if z == nil {
		t.Fatal("empty")
	}
	z.release()
	a.release()
	b := get("xy")
	b.release()
	if _, err := os.Stat(filepath.Join(c.lock.Name(), a.path)); !os.IsNotExist(err) {
		t.Fatal("missing eviction")
	}
	if get("x") == nil {
		t.Fatal("space not reclaimed")
	}
}

func TestRetry(t *testing.T) {
	c := testCache(t, 1, 2)
	for _, bad := range []string{"xx", ""} {
		if b, e := c.acquire(t.Context(), key("ok"), write(bad)); e == nil || b != nil {
			t.Fatal("invalid data accepted")
		}
	}
	b, e := c.acquire(t.Context(), key("ok"), write("ok"))
	if e != nil || b == nil {
		t.Fatal(e)
	}
	defer b.release()
	if data, e := os.ReadFile(filepath.Join(c.lock.Name(), b.path)); e != nil || string(data) != "ok" {
		t.Fatal(e)
	}
}

func TestSharing(t *testing.T) {
	c := testCache(t, 1, 2)
	start, finish := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	read := func(ctx context.Context, b []byte, off uint64) (int, error) {
		if reads.Add(1) == 1 {
			close(start)
		}
		<-finish
		return write("ok")(ctx, b, off)
	}
	done := make(chan *backingFile, 2)
	get := func() { b, _ := c.acquire(t.Context(), key("ok"), read); done <- b }
	go get()
	<-start
	go get()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if b, e := c.acquire(ctx, key("ok"), read); b != nil || !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
	close(finish)
	a, b := <-done, <-done
	if a == nil || b != a || reads.Load() != 1 {
		t.Fatal("duplicate fill")
	}
	a.release()
	b.release()
}

func TestCancelledFillReleasesSpace(t *testing.T) {
	c := testCache(t, 1, 2)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := c.acquire(ctx, key("ok"), func(ctx context.Context, b []byte, off uint64) (int, error) {
		cancel()
		return write("ok")(ctx, b, off)
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	a, e := c.acquire(t.Context(), key("ok"), write("ok"))
	if e != nil || a == nil {
		t.Fatal(e)
	}
	b, e := c.acquire(t.Context(), key("ok"), write("ok"))
	if e != nil || b == nil {
		t.Fatal(e)
	}
	a.release()
	if x, e := c.acquire(t.Context(), key("x"), write("x")); e != nil || x != nil {
		t.Fatal("evicted pinned file")
	}
	b.release()
	x, e := c.acquire(t.Context(), key("x"), write("x"))
	if e != nil || x == nil {
		t.Fatal(e)
	}
	x.release()
}

func TestInputCacheRestart(t *testing.T) {
	root := t.TempDir()
	a, err := NewInputCache(root, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewInputCache(root, 1, 2); err == nil {
		t.Fatal("two owners")
	}
	b, e := a.acquire(t.Context(), key("ok"), write("ok"))
	if e != nil || b == nil {
		t.Fatal(e)
	}
	b.release()
	a.Close()
	c, err := NewInputCache(root, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, e := os.Stat(filepath.Join(c.lock.Name(), b.path)); !os.IsNotExist(e) {
		t.Fatal("stale cache")
	}
}

func TestUnsafeDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Symlink(root, root+"/bb-fuse-inputs"); err != nil {
		t.Fatal(err)
	}
	if c, e := NewInputCache(root, 1, 2); e == nil {
		c.Close()
		t.Fatal("accepted symlink")
	}
	if err := os.Remove(root + "/bb-fuse-inputs"); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0777); err != nil {
		t.Fatal(err)
	}
	if c, e := NewInputCache(root, 1, 2); e == nil {
		c.Close()
		t.Fatal("accepted public parent")
	}
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	if c, e := NewInputCache(root+"/../"+filepath.Base(root), 1, 2); e == nil {
		c.Close()
		t.Fatal("accepted ambiguous path")
	}
	c, e := NewInputCache(root, 1, 2)
	if e != nil {
		t.Fatal(e)
	}
	c.Close()
}
