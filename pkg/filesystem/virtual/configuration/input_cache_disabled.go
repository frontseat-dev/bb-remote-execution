//go:build !linux

package configuration

import "errors"

type FUSEInputCache struct{}

func NewFUSEInputCache(string, int, int64) (*FUSEInputCache, error) {
	return nil, errors.New("FUSE input caching requires Linux")
}
func (*FUSEInputCache) Attach(Mount)    {}
func (*FUSEInputCache) Close() error    { return nil }
func (*FUSEInputCache) enable(any, any) {}
