//go:build windows
// +build windows

package winfsp

import (
	"sync"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	path "github.com/buildbarn/bb-storage/pkg/filesystem/path"

	"golang.org/x/sys/windows"
)

// openedNodesPool holds the state of nodes that are opened by WinFSP.
type openedNodesPool struct {
	nodeLock   sync.Mutex
	handles    map[uintptr]*openedNode
	nextHandle uintptr
	// normalizer mirrors the case-sensitivity of the underlying VFS.
	// It is used when matching open-handle records against the rename
	// source name, so that handles opened under different-cased
	// spellings of the same entry (only possible on case-insensitive
	// mounts) are all kept in sync after a rename. This matches how the
	// VFS itself resolves names, which keys entries by NormalizedComponent.
	normalizer virtual.ComponentNormalizer
}

type openedNode struct {
	name      path.Component
	parent    virtual.Directory
	node      virtual.DirectoryChild
	shareMask virtual.ShareMask
}

func newOpenedNodesPool(normalizer virtual.ComponentNormalizer) openedNodesPool {
	return openedNodesPool{
		handles:    make(map[uintptr]*openedNode),
		nextHandle: 1,
		normalizer: normalizer,
	}
}

func (ofp *openedNodesPool) nodeForHandle(handle uintptr) (virtual.DirectoryChild, error) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	node, ok := ofp.handles[handle]
	if !ok {
		return virtual.DirectoryChild{}, windows.STATUS_INVALID_HANDLE
	}
	return node.node, nil
}

func (ofp *openedNodesPool) nodeForDirectoryHandle(handle uintptr) (virtual.Directory, error) {
	child, err := ofp.nodeForHandle(handle)
	if err != nil {
		return nil, err
	}
	dir, _ := child.GetPair()
	if dir == nil {
		return nil, windows.STATUS_NOT_A_DIRECTORY
	}
	return dir, nil
}

func (ofp *openedNodesPool) nodeForLeafHandle(handle uintptr) (virtual.Leaf, error) {
	child, err := ofp.nodeForHandle(handle)
	if err != nil {
		return nil, err
	}
	_, leaf := child.GetPair()
	if leaf == nil {
		return nil, windows.STATUS_FILE_IS_A_DIRECTORY
	}
	return leaf, nil
}

func (ofp *openedNodesPool) trackedNodeForHandle(handle uintptr) (openedNode, error) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	node, ok := ofp.handles[handle]
	if !ok {
		return openedNode{}, windows.STATUS_INVALID_HANDLE
	}
	return *node, nil
}

func (ofp *openedNodesPool) updateLocationAfterRename(node virtual.DirectoryChild, oldParent virtual.Directory, oldName path.Component, newParent virtual.Directory, newName path.Component) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	// Match handle records the same way the VFS resolves names: by
	// NormalizedComponent rather than by raw path.Component equality.
	// On case-insensitive mounts two handles to the same entry may hold
	// different-cased spellings (e.g. "A.TXT" and "a.txt"); a raw == on
	// path.Component is case-sensitive and would leave the sibling
	// handle's record pointing at the pre-rename name, breaking later
	// delete-on-close and SetReparsePoint operations on that handle.
	oldNameNormalized := ofp.normalizer.Normalize(oldName)
	for _, opened := range ofp.handles {
		if opened.node == node && opened.parent == oldParent && ofp.normalizer.Normalize(opened.name) == oldNameNormalized {
			opened.parent = newParent
			opened.name = newName
		}
	}
}

func (ofp *openedNodesPool) createHandle(parent virtual.Directory, name path.Component, node virtual.DirectoryChild, shareMask virtual.ShareMask) uintptr {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	handle := ofp.nextHandle
	ofp.nextHandle++
	ofp.handles[handle] = &openedNode{
		parent:    parent,
		name:      name,
		node:      node,
		shareMask: shareMask,
	}
	return handle
}

func (ofp *openedNodesPool) removeHandle(handle uintptr) (*openedNode, error) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	node, ok := ofp.handles[handle]
	if !ok {
		return nil, windows.STATUS_INVALID_HANDLE
	}
	delete(ofp.handles, handle)
	return node, nil
}
