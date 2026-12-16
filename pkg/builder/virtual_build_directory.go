package builder

import (
	"context"
	"os"
	"syscall"

	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type virtualBuildDirectoryOptions struct {
	directoryFetcher        re_cas.DirectoryFetcher
	readInfo                cas.ReadInfo
	blobUploader            re_cas.BlobUploader
	symlinkFactory          virtual.SymlinkFactory
	characterDeviceFactory  virtual.CharacterDeviceFactory
	handleAllocator         virtual.StatefulHandleAllocator
	defaultAttributesSetter virtual.DefaultAttributesSetter
	clock                   clock.Clock
}

type virtualBuildDirectory struct {
	virtual.PrepopulatedDirectory
	options *virtualBuildDirectoryOptions
}

// NewVirtualBuildDirectory creates a BuildDirectory that is backed by a
// virtual.PrepopulatedDirectory. Instead of creating all files in the
// input root explicitly, it calls PrepopulatedDirectory.CreateChildren
// to add special file and directory nodes whose contents are read on
// demand.
func NewVirtualBuildDirectory(directory virtual.PrepopulatedDirectory, directoryFetcher re_cas.DirectoryFetcher, readInfo cas.ReadInfo, blobUploader re_cas.BlobUploader, symlinkFactory virtual.SymlinkFactory, characterDeviceFactory virtual.CharacterDeviceFactory, handleAllocator virtual.StatefulHandleAllocator, defaultAttributesSetter virtual.DefaultAttributesSetter, clock clock.Clock) BuildDirectory {
	return &virtualBuildDirectory{
		PrepopulatedDirectory: directory,
		options: &virtualBuildDirectoryOptions{
			directoryFetcher:        directoryFetcher,
			readInfo:                readInfo,
			blobUploader:            blobUploader,
			symlinkFactory:          symlinkFactory,
			characterDeviceFactory:  characterDeviceFactory,
			handleAllocator:         handleAllocator,
			defaultAttributesSetter: defaultAttributesSetter,
			clock:                   clock,
		},
	}
}

func (d *virtualBuildDirectory) EnterBuildDirectory(name path.Component) (BuildDirectory, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return nil, err
	}
	directory, _ := child.GetPair()
	if directory == nil {
		return nil, syscall.ENOTDIR
	}
	return &virtualBuildDirectory{
		PrepopulatedDirectory: directory,
		options:               d.options,
	}, nil
}

func (virtualBuildDirectory) Close() error {
	// Virtual directories do not need to be released explicitly.
	return nil
}

func (d *virtualBuildDirectory) EnterParentPopulatableDirectory(name path.Component) (ParentPopulatableDirectory, error) {
	return d.EnterBuildDirectory(name)
}

func (d *virtualBuildDirectory) EnterUploadableDirectory(name path.Component) (UploadableDirectory, error) {
	return d.EnterBuildDirectory(name)
}

func (d *virtualBuildDirectory) InstallHooks(filePool pool.FilePool, errorLogger util.ErrorLogger) {
	do := d.options
	namedAttributesFactory := virtual.NewInMemoryNamedAttributesFactory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				do.defaultAttributesSetter,
				virtual.InNamedAttributeDirectoryNamedAttributesFactory,
			),
			do.handleAllocator,
		),
		do.symlinkFactory,
		errorLogger,
		do.handleAllocator,
		do.clock,
	)
	d.PrepopulatedDirectory.InstallHooks(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				do.defaultAttributesSetter,
				namedAttributesFactory,
			),
			do.handleAllocator,
		),
		do.symlinkFactory,
		errorLogger,
		do.defaultAttributesSetter,
		namedAttributesFactory,
	)
}

func (d *virtualBuildDirectory) MergeDirectoryContents(ctx context.Context, errorLogger util.ErrorLogger, digest digest.Digest, monitor access.UnreadDirectoryMonitor, preservedFiles map[string]struct{}) error {
	initialContentsFetcher := virtual.NewCASInitialContentsFetcher(
		ctx,
		re_cas.NewDecomposedDirectoryWalker(d.options.directoryFetcher, digest),
		virtual.NewStatelessHandleAllocatingCASFileFactory(
			virtual.NewBlobAccessCASFileFactory(
				ctx,
				d.options.readInfo,
				errorLogger,
			),
			d.options.handleAllocator.New(),
		),
		d.options.symlinkFactory,
		digest.GetDigestFunction(),
	)
	if monitor != nil {
		initialContentsFetcher = virtual.NewAccessMonitoringInitialContentsFetcher(initialContentsFetcher, monitor)
	}
	return mergeVirtualBuildDirectoryContents(ctx, d.PrepopulatedDirectory, initialContentsFetcher, nil, preservedFiles)
}

// verifyPreservedLeaf checks that a tool input of a persistent worker that
// was preserved still corresponds to the one that the new action declares,
// which is represented by newLeaf. Files backed by the Content Addressable
// Storage can't be modified, but a previous action may have replaced them.
//
// There is no equivalent for native build directories. Those would need to
// hash every tool input for every action. It would also not be sufficient,
// as files are hardlinked from a cache. If a file is modified in place, the
// input root of the next session would contain the same modification.
func verifyPreservedLeaf(ctx context.Context, directory virtual.PrepopulatedDirectory, name path.Component, newLeaf virtual.LinkableLeaf) error {
	newDigests := virtual.ApplyGetContainingDigests{Context: ctx}
	if !newLeaf.VirtualApply(&newDigests) || newDigests.Err != nil {
		return status.Error(codes.Internal, "Persistent worker tool input is not backed by a Content Addressable Storage object")
	}
	newDigest, newOK := newDigests.ContainingDigests.First()
	if !newOK || newDigests.ContainingDigests.Length() != 1 {
		return status.Error(codes.Internal, "Persistent worker tool input has no declared digest")
	}

	existingChild, err := directory.LookupChild(name)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.FailedPrecondition, "Persistent worker preserved tool input was removed")
	}
	_, existingLeaf := existingChild.GetPair()
	if existingLeaf == nil {
		return status.Error(codes.FailedPrecondition, "Persistent worker preserved tool input was replaced by a directory")
	}
	existingDigests := virtual.ApplyGetContainingDigests{Context: ctx}
	if !existingLeaf.VirtualApply(&existingDigests) || existingDigests.Err != nil {
		return status.Error(codes.FailedPrecondition, "Persistent worker preserved tool input content does not match declared digest")
	}
	existingDigest, existingOK := existingDigests.ContainingDigests.First()
	if !existingOK || existingDigests.ContainingDigests.Length() != 1 ||
		existingDigest.GetKey(digest.KeyWithInstance) != newDigest.GetKey(digest.KeyWithInstance) {
		return status.Error(codes.FailedPrecondition, "Persistent worker preserved tool input content does not match declared digest")
	}
	return nil
}

func mergeVirtualBuildDirectoryContents(ctx context.Context, directory virtual.PrepopulatedDirectory, fetcher virtual.InitialContentsFetcher, pathTrace *path.Trace, preservedFiles map[string]struct{}) error {
	children, err := fetcher.FetchContents(func(name path.Component) virtual.FileReadMonitor { return nil })
	if err != nil {
		return err
	}
	defer func() {
		for _, child := range children {
			if _, leaf := child.GetPair(); leaf != nil {
				leaf.Unlink()
			}
		}
	}()
	for name, child := range children {
		childPath := pathTrace.Append(name)
		childFetcher, leaf := child.GetPair()
		if childFetcher == nil {
			if _, ok := preservedFiles[childPath.GetUNIXString()]; ok {
				if err := verifyPreservedLeaf(ctx, directory, name, leaf); err != nil {
					return util.StatusWrapf(err, "Failed to verify persistent worker tool input %#v", childPath.GetUNIXString())
				}
				leaf.Unlink()
				delete(children, name)
			}
			continue
		}
		existing, err := directory.LookupChild(name)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		existingDirectory, _ := existing.GetPair()
		if existingDirectory == nil {
			return syscall.ENOTDIR
		}
		if err := mergeVirtualBuildDirectoryContents(ctx, existingDirectory, childFetcher, childPath, preservedFiles); err != nil {
			return err
		}
		delete(children, name)
	}
	if err := directory.CreateChildren(children, false); err != nil {
		return err
	}
	children = nil
	return nil
}

func (d *virtualBuildDirectory) UploadFile(ctx context.Context, name path.Component, digestFunction digest.Function, writableFileUploadDelay <-chan struct{}) (digest.Digest, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return digest.BadDigest, err
	}
	if _, leaf := child.GetPair(); leaf != nil {
		p := virtual.ApplyUploadFile{
			Context:                 ctx,
			BlobUploader:            d.options.blobUploader,
			DigestFunction:          digestFunction,
			WritableFileUploadDelay: writableFileUploadDelay,
		}
		if !child.GetNode().VirtualApply(&p) {
			panic("build directory contains leaves that don't handle ApplyUploadFile")
		}
		return p.Digest, p.Err
	}
	return digest.BadDigest, syscall.EISDIR
}

func (d *virtualBuildDirectory) Lstat(name path.Component) (filesystem.FileInfo, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return filesystem.FileInfo{}, err
	}
	if _, leaf := child.GetPair(); leaf != nil {
		return virtual.GetFileInfo(name, leaf), nil
	}
	return filesystem.NewFileInfo(name, filesystem.FileTypeDirectory, false), nil
}

func (d *virtualBuildDirectory) Mkdir(name path.Component, mode os.FileMode) error {
	return d.CreateChildren(map[path.Component]virtual.InitialChild{
		name: virtual.InitialChild{}.FromDirectory(virtual.EmptyInitialContentsFetcher),
	}, false)
}

func (d *virtualBuildDirectory) Mknod(name path.Component, perm os.FileMode, deviceNumber filesystem.DeviceNumber) error {
	if perm&os.ModeType != os.ModeDevice|os.ModeCharDevice {
		return status.Error(codes.InvalidArgument, "The provided file mode is not for a character device")
	}
	characterDevice := d.options.characterDeviceFactory.LookupCharacterDevice(deviceNumber)
	if err := d.CreateChildren(map[path.Component]virtual.InitialChild{
		name: virtual.InitialChild{}.FromLeaf(characterDevice),
	}, false); err != nil {
		characterDevice.Unlink()
		return err
	}
	return nil
}

func (d *virtualBuildDirectory) Readlink(name path.Component) (path.Parser, error) {
	child, err := d.LookupChild(name)
	if err != nil {
		return nil, err
	}

	_, leaf := child.GetPair()
	if leaf == nil {
		return nil, syscall.EISDIR
	}

	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(context.TODO(), virtual.AttributesMaskSymlinkTarget, &attributes)
	symlinkTarget, ok := attributes.GetSymlinkTarget()
	if !ok {
		return nil, syscall.EINVAL
	}
	return symlinkTarget, nil
}
