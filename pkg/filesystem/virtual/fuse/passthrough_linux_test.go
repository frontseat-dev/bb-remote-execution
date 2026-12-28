package fuse

import (
	"context"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type inputTestLeaf struct {
	virtual.Leaf
	content string
}

func (l inputTestLeaf) VirtualApply(data any) bool {
	p, ok := data.(*virtual.ApplyImmutableInput)
	if ok {
		p.Digest = key(l.content)
	}
	return ok
}
func (l inputTestLeaf) VirtualRead(ctx context.Context, b []byte, off uint64) (int, bool, virtual.Status) {
	n := copy(b, l.content[off:])
	return n, int(off)+n == len(l.content), virtual.StatusOK
}

type testBackingServer struct {
	opened, closed    int
	openErr, closeErr syscall.Errno
}

func (s *testBackingServer) RegisterBackingFd(*fuse.BackingMap) (int32, syscall.Errno) {
	s.opened++
	return 7, s.openErr
}
func (s *testBackingServer) UnregisterBackingFd(id int32) syscall.Errno {
	s.closed++
	return s.closeErr
}

func TestInputMountSharedHandles(t *testing.T) {
	s := new(testBackingServer)
	m := inputMount{server: s, cache: testCache(t, 1, 2), refs: make(map[uint64]*inputRef)}
	check := func(node uint64, content string, want int32) {
		t.Helper()
		var out fuse.OpenOut
		status := m.open(t.Context(), node, inputTestLeaf{content: content}, &out)
		if status != fuse.OK || out.BackingID != want || out.Fh == 0 {
			t.Fatalf("open %d: %v %+v", node, status, out)
		}
	}
	check(1, "ok", 7)
	check(1, "ok", 7)
	m.release(1)
	if s.opened != 1 || s.closed != 0 {
		t.Fatal("shared descriptor closed early")
	}
	check(2, "x", 0)
	m.release(1)
	if s.closed != 1 {
		t.Fatal("last release did not unregister")
	}
	check(2, "x", 0)
	m.release(2)
	m.release(2)
	check(2, "x", 7)
	m.release(2)
	if len(m.refs) != 0 || s.opened != 2 || s.closed != 2 {
		t.Fatal("unbalanced registrations")
	}
}

func TestInputMountRegistrationFailure(t *testing.T) {
	for _, register := range []bool{true, false} {
		s := new(testBackingServer)
		if register {
			s.openErr = syscall.EPERM
		} else {
			s.closeErr = syscall.EIO
		}
		m := inputMount{server: s, cache: testCache(t, 1, 2), refs: make(map[uint64]*inputRef)}
		var out fuse.OpenOut
		if status := m.open(t.Context(), 1, inputTestLeaf{content: "ok"}, &out); status != fuse.OK || out.Fh == 0 || (out.BackingID == 0) != register {
			t.Fatalf("%v %+v", status, out)
		}
		m.release(1)
		out = fuse.OpenOut{}
		if status := m.open(t.Context(), 2, inputTestLeaf{content: "x"}, &out); status != fuse.OK || out.Fh != 0 || s.opened != 1 {
			t.Fatal("retried unavailable passthrough")
		}
	}
}
