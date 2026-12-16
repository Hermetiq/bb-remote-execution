package builder

import (
	"context"
	"sync"

	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"
)

type cleanBuildDirectoryCreator struct {
	base        BuildDirectoryCreator
	idleInvoker *cleaner.IdleInvoker
}

// NewCleanBuildDirectoryCreator is an adapter for BuildDirectoryCreator
// that upon acquisition and release calls into a Cleaner. This Cleaner
// may, for example, be set up to empty out the build directory. This
// guarantees that build actions aren't able to see data left behind by
// ones that ran previously.
func NewCleanBuildDirectoryCreator(base BuildDirectoryCreator, idleInvoker *cleaner.IdleInvoker) BuildDirectoryCreator {
	return &cleanBuildDirectoryCreator{
		base:        base,
		idleInvoker: idleInvoker,
	}
}

func (dc *cleanBuildDirectoryCreator) GetBuildDirectory(ctx context.Context, actionDigestIfNotRunInParallel *digest.Digest) (BuildDirectory, *path.Trace, error) {
	if err := dc.idleInvoker.Acquire(ctx); err != nil {
		return nil, nil, util.StatusWrap(err, "Failed to clean before acquiring build directory")
	}
	buildDirectory, buildDirectoryPath, err := dc.base.GetBuildDirectory(ctx, actionDigestIfNotRunInParallel)
	if err != nil {
		dc.idleInvoker.Release(ctx)
		return nil, nil, err
	}
	return &cleanBuildDirectory{
		BuildDirectory: buildDirectory,
		idleInvoker:    dc.idleInvoker,
		context:        ctx,
	}, buildDirectoryPath, nil
}

type cleanBuildDirectory struct {
	BuildDirectory
	idleInvoker *cleaner.IdleInvoker
	context     context.Context

	// Close is idempotent so that a failed retirement can be retried by
	// PersistentWorkerSessionPool. The IdleInvoker's use count is
	// decremented exactly once here (even when the cleaner fails), so a
	// re-entrant Close must not release it again; doing so would either
	// panic ("zero use count") or corrupt another session's count.
	closeOnce sync.Once
	closeErr  error
}

func (d *cleanBuildDirectory) Close() error {
	d.closeOnce.Do(func() {
		err1 := d.BuildDirectory.Close()
		// Release is always invoked and the use count is always
		// decremented (even if cleaning fails), so it must run exactly
		// once regardless of how often Close is retried.
		err2 := d.idleInvoker.Release(d.context)
		switch {
		case err1 != nil:
			d.closeErr = err1
		case err2 != nil:
			d.closeErr = util.StatusWrap(err2, "Failed to clean after releasing build directory")
		}
	})
	return d.closeErr
}
