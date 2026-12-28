package configuration

import (
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/fuse"
	go_fuse "github.com/hanwen/go-fuse/v2/fuse"
)

// FUSEInputCache shares verified input files across the worker's recording mounts.
type FUSEInputCache struct{ *fuse.InputCache }

func NewFUSEInputCache(directory string, files int, size int64) (*FUSEInputCache, error) {
	cache, err := fuse.NewInputCache(directory, files, size)
	if err != nil {
		return nil, err
	}
	return &FUSEInputCache{cache}, nil
}

func (c *FUSEInputCache) Attach(m Mount) {
	if mount, ok := m.(*fuseMount); ok {
		mount.inputCache = c
	}
}

func (c *FUSEInputCache) enable(raw fuse.RawFileSystem, server *go_fuse.Server) {
	c.Enable(raw, server)
}
