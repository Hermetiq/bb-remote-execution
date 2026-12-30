//go:build windows
// +build windows

package winfsp

import (
	"sync"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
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
	// handlesByName indexes the handles that are not detached by the
	// name of the directory entry through which they were opened.
	handlesByName map[virtual.NormalizedComponent]map[uintptr]*openedNode
	// detachingNodes holds the files whose paths are being released by
	// FileSystem.NotifyRemoval(), keyed by the path known to WinFSP.
	detachingNodes map[string]virtual.DirectoryChild
}

type openedNode struct {
	name      path.Component
	parent    virtual.Directory
	node      virtual.DirectoryChild
	fileType  filesystem.FileType
	shareMask virtual.ShareMask
	// winfspPath is the path of the file, as known by WinFSP.
	winfspPath string
	// detached is set if the directory entry through which the node was
	// opened has been removed. As another file may have been created
	// under the same name, the parent directory and name must no longer
	// be used to alter the directory.
	detached bool
}

func newOpenedNodesPool(normalizer virtual.ComponentNormalizer) openedNodesPool {
	return openedNodesPool{
		handles:        make(map[uintptr]*openedNode),
		nextHandle:     1,
		normalizer:     normalizer,
		handlesByName:  make(map[virtual.NormalizedComponent]map[uintptr]*openedNode),
		detachingNodes: make(map[string]virtual.DirectoryChild),
	}
}

func (ofp *openedNodesPool) attachLocked(handle uintptr, node *openedNode) {
	name := ofp.normalizer.Normalize(node.name)
	handles, ok := ofp.handlesByName[name]
	if !ok {
		handles = make(map[uintptr]*openedNode, 1)
		ofp.handlesByName[name] = handles
	}
	handles[handle] = node
}

func (ofp *openedNodesPool) detachLocked(handle uintptr, node *openedNode) {
	name := ofp.normalizer.Normalize(node.name)
	if handles, ok := ofp.handlesByName[name]; ok {
		delete(handles, handle)
		if len(handles) == 0 {
			delete(ofp.handlesByName, name)
		}
	}
}

// detachNodes marks all handles that were opened through a given
// directory entry as being detached. If any of these refer to a file,
// that file is returned.
func (ofp *openedNodesPool) detachNodes(parent virtual.Directory, name path.Component) (openedNode, bool) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	var file openedNode
	foundFile := false
	for handle, opened := range ofp.handlesByName[ofp.normalizer.Normalize(name)] {
		if opened.parent != parent {
			continue
		}
		opened.detached = true
		ofp.detachLocked(handle, opened)
		if _, leaf := opened.node.GetPair(); leaf != nil {
			file = *opened
			foundFile = true
		}
	}
	return file, foundFile
}

// getParentsForName returns the directories containing a given name
// through which nodes are currently opened.
func (ofp *openedNodesPool) getParentsForName(name path.Component) map[virtual.Directory]struct{} {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	parents := map[virtual.Directory]struct{}{}
	for _, opened := range ofp.handlesByName[ofp.normalizer.Normalize(name)] {
		parents[opened.parent] = struct{}{}
	}
	return parents
}

func (ofp *openedNodesPool) setDetachingNode(winfspPath string, node virtual.DirectoryChild) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	ofp.detachingNodes[winfspPath] = node
}

func (ofp *openedNodesPool) clearDetachingNode(winfspPath string) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	delete(ofp.detachingNodes, winfspPath)
}

func (ofp *openedNodesPool) getDetachingNode(winfspPath string) (virtual.DirectoryChild, bool) {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	node, ok := ofp.detachingNodes[winfspPath]
	return node, ok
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

func (ofp *openedNodesPool) regularFileForHandle(handle uintptr) (virtual.Leaf, error) {
	openNode, err := ofp.trackedNodeForHandle(handle)
	if err != nil {
		return nil, err
	}
	_, leaf := openNode.node.GetPair()
	if leaf == nil {
		return nil, windows.STATUS_FILE_IS_A_DIRECTORY
	}
	if openNode.fileType != filesystem.FileTypeRegularFile {
		return nil, windows.STATUS_ACCESS_DENIED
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

func (ofp *openedNodesPool) updateLocationAfterRename(node virtual.DirectoryChild, oldParent virtual.Directory, oldName path.Component, newParent virtual.Directory, newName path.Component, newWinFSPPath string) {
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
	for handle, opened := range ofp.handles {
		if !opened.detached && opened.node == node && opened.parent == oldParent && ofp.normalizer.Normalize(opened.name) == oldNameNormalized {
			ofp.detachLocked(handle, opened)
			opened.parent = newParent
			opened.name = newName
			opened.winfspPath = newWinFSPPath
			ofp.attachLocked(handle, opened)
		}
	}
}

func (ofp *openedNodesPool) createHandle(node openedNode) uintptr {
	ofp.nodeLock.Lock()
	defer ofp.nodeLock.Unlock()
	handle := ofp.nextHandle
	ofp.nextHandle++
	ofp.handles[handle] = &node
	if node.parent != nil && !node.detached {
		ofp.attachLocked(handle, &node)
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
	if node.parent != nil && !node.detached {
		ofp.detachLocked(handle, node)
	}
	return node, nil
}
