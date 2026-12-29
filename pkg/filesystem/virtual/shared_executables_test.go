package virtual_test

import (
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"testing"
)

func TestSharedExecutablesRequireBoundDirectory(t *testing.T) {
	d := digest.MustNewFunction("", 1).NewGenerator(0).Sum()
	arg := "--cas-tree=" + d.GetHashString() + "/0:tools/go"
	for _, tc := range []struct {
		argv []string
		want bool
	}{
		{[]string{"/bin/sh", "setup", arg, "go"}, true},
		{[]string{"/bin/sh", "setup", "go", arg}, false},
		{[]string{"/bin/sh", "setup", arg + "2", "go"}, false},
		{[]string{"/bin/sh", "setup", "--cas-tree=other/0:tools/go", "go"}, false},
	} {
		trees := virtual.SharedExecutableTrees(tc.argv)
		if got := trees.Child("tools", d).Child("go", d).Shared(); got != tc.want {
			t.Errorf("%v: shared=%v", tc.argv, got)
		}
	}
}
