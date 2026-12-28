package builder

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
)

type fixedBuildDirectoryCreator struct {
	base BuildDirectoryCreator
	name path.Component
}

// NewFixedBuildDirectoryCreator is an adapter for BuildDirectoryCreator
// that causes build actions to be executed inside a subdirectory of the
// build directory that has the same name for every action. This makes
// the absolute path of the input root the same for every action, which
// is needed if what an action produces depends on where it runs (e.g.,
// debug information that contains absolute paths).
//
// As only one action can use the subdirectory at a time, this adapter
// may only be used for build directories that execute at most one
// action at a time: one runner, of a concurrency of 1. If a second
// action were to be executed, creating the subdirectory fails, as it
// already exists. Actions never share a subdirectory.
func NewFixedBuildDirectoryCreator(base BuildDirectoryCreator, name path.Component) BuildDirectoryCreator {
	return &fixedBuildDirectoryCreator{
		base: base,
		name: name,
	}
}

func (dc *fixedBuildDirectoryCreator) GetBuildDirectory(ctx context.Context, actionDigestIfNotRunInParallel *digest.Digest) (BuildDirectory, *path.Trace, error) {
	parentDirectory, parentDirectoryPath, err := dc.base.GetBuildDirectory(ctx, actionDigestIfNotRunInParallel)
	if err != nil {
		return nil, nil, err
	}
	return createSubdirectoryBuildDirectory(parentDirectory, parentDirectoryPath, dc.name)
}
