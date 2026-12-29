package resources

import "testing"

func TestAdmission(t *testing.T) {
	var p Pool
	host := Amount{4, 8}
	if !p.TryAcquire(host, Amount{2, 6}) {
		t.Fatal("first")
	}
	for _, r := range []Amount{{3, 1}, {1, 3}, {5, 1}} {
		if p.TryAcquire(host, r) {
			t.Fatal("overcommitted", r)
		}
	}
	if p.TryAcquire(Amount{8, 16}, Amount{4, 8}) {
		t.Fatal("changed active limit")
	}
	if !p.TryAcquire(host, Amount{2, 2}) {
		t.Fatal("exact fit")
	}
	p.Release(host, Amount{2, 6})
	p.Release(host, Amount{2, 2})
	if !p.TryAcquire(host, Amount{8, 16}) || p.TryAcquire(host, Amount{1, 1}) {
		t.Fatal("oversized action must run alone")
	}
	p.Release(host, Amount{8, 16})
	if !p.TryAcquire(Amount{8, 16}, Amount{8, 16}) {
		t.Fatal("did not switch limits after drain")
	}
}
