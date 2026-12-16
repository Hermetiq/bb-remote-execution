package builder

import (
	"context"
	"io"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// verifyPreservedFileContent reads the on-disk file referenced by
// directory and name, hashes it using the digest function associated
// with expected, and returns a FailedPrecondition error if the
// resulting digest does not match.
//
// Preserved persistent worker tool inputs are retained across actions to
// avoid re-materializing them. Their on-disk content must keep matching
// the digest declared by every action reusing the session; otherwise the
// WorkRequest.Inputs manifest would claim a digest that no longer
// corresponds to the bytes served to the compiler.
func verifyPreservedFileContent(directory filesystem.Directory, name path.Component, expected digest.Digest) error {
	file, err := directory.OpenRead(name)
	if err != nil {
		return util.StatusWrapWithCode(err, codes.FailedPrecondition, "Failed to open preserved file")
	}
	size, err := file.Len()
	if err != nil {
		file.Close()
		return util.StatusWrapWithCode(err, codes.Internal, "Failed to determine size of preserved file")
	}
	generator := expected.GetDigestFunction().NewGenerator(size)
	_, copyErr := io.Copy(generator, io.NewSectionReader(file, 0, size))
	closeErr := file.Close()
	if copyErr != nil {
		return util.StatusWrapWithCode(copyErr, codes.Internal, "Failed to read preserved file")
	}
	if closeErr != nil {
		return util.StatusWrapWithCode(closeErr, codes.Internal, "Failed to close preserved file")
	}
	actual := generator.Sum()
	if actual.GetSizeBytes() != expected.GetSizeBytes() || actual.GetHashString() != expected.GetHashString() {
		return status.Error(codes.FailedPrecondition, "Persistent worker preserved tool input content does not match declared digest")
	}
	return nil
}

// verifyPreservedLeafContent ensures that the leaf that is already
// present in directory still corresponds to the tool input declared by
// the new action, which is represented by newLeaf.
//
// Tool inputs preserved between persistent worker actions must remain
// immutable. CAS-backed leaves are read-only and cannot be mutated in
// place, but a buggy or malicious action may replace a preserved leaf
// with a different one (for example a writable file). Comparing the
// declared digests of the new and existing leaves detects such
// replacement and retires the session instead of serving tampered bytes
// under the original digest.
func verifyPreservedLeafContent(ctx context.Context, directory virtual.PrepopulatedDirectory, name path.Component, newLeaf virtual.LinkableLeaf) error {
	// The new leaf is the freshly declared tool input for the new
	// action. As it is materialized from the Content Addressable
	// Storage, it carries the declared digest.
	newDigests := virtual.ApplyGetContainingDigests{Context: ctx}
	if !newLeaf.VirtualApply(&newDigests) || newDigests.Err != nil {
		return status.Error(codes.Internal, "Persistent worker tool input is not backed by a Content Addressable Storage object")
	}
	newDigest, newOK := newDigests.ContainingDigests.First()
	if !newOK || newDigests.ContainingDigests.Length() != 1 {
		return status.Error(codes.Internal, "Persistent worker tool input has no declared digest")
	}

	// Look up the leaf that was preserved from the previous action.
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
