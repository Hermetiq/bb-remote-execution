//go:build windows
// +build windows

package winfsp_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"
	"unsafe"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	bb_path "github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/stretchr/testify/require"

	"golang.org/x/sys/windows"
)

// mappedFile is a read-only memory mapping of a file.
type mappedFile struct {
	file windows.Handle
	data []byte
}

func mapFile(path string) (*mappedFile, error) {
	pathUTF16, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	file, err := windows.CreateFile(
		pathUTF16,
		windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(file, &info); err != nil {
		windows.CloseHandle(file)
		return nil, fmt.Errorf("stat: %w", err)
	}
	section, err := windows.CreateFileMapping(file, nil, windows.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		windows.CloseHandle(file)
		return nil, fmt.Errorf("create mapping: %w", err)
	}
	address, err := windows.MapViewOfFile(section, windows.FILE_MAP_READ, 0, 0, 0)
	windows.CloseHandle(section)
	if err != nil {
		windows.CloseHandle(file)
		return nil, fmt.Errorf("map view: %w", err)
	}
	return &mappedFile{
		file: file,
		data: unsafe.Slice(
			*(**byte)(unsafe.Pointer(&address)),
			int(info.FileSizeHigh)<<32|int(info.FileSizeLow)),
	}, nil
}

// contents copies the contents of the mapping, converting errors that
// occur while paging in data to regular ones.
func (m *mappedFile) contents() (contents []byte, err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("access mapped data: %v", r)
		}
	}()
	return bytes.Clone(m.data), nil
}

func (m *mappedFile) closeFile() {
	if m.file != 0 {
		windows.CloseHandle(m.file)
		m.file = 0
	}
}

func (m *mappedFile) unmap() {
	if m.data != nil {
		windows.UnmapViewOfFile(uintptr(unsafe.Pointer(unsafe.SliceData(m.data))))
		m.data = nil
	}
}

func readMappedFile(path string) ([]byte, error) {
	m, err := mapFile(path)
	if err != nil {
		return nil, err
	}
	defer m.closeFile()
	defer m.unmap()
	return m.contents()
}

// Build directories get repopulated underneath processes that may still
// have files from a previous build action opened or mapped into memory.
// This is always the case for persistent workers, but it may also happen
// if Windows retains the pages of a file that is no longer in use.
//
// WinFSP identifies files by path. If the previous file isn't detached
// from its path, any attempts to map the new file into memory yields
// the contents of the previous one.
func TestWinFSPFileSystemReplaceMappedFile(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd, mount, rootDir, _ := createWinFSPForTest(t, dependenciesGroup, false)
		defer bd.Close()
		require.NoError(t, mount.Expose(dependenciesGroup, rootDir))

		staging, err := rootDir.CreateAndEnterPrepopulatedDirectory(bb_path.MustNewComponent("staging"))
		require.NoError(t, err)
		stagedFiles := 0
		newLeaf := func(contents []byte) virtual.LinkableLeaf {
			name := fmt.Sprintf("file%d", stagedFiles)
			stagedFiles++
			require.NoError(t, os.WriteFile(filepath.Join(vfsPath, "staging", name), contents, 0o644))
			child, err := staging.LookupChild(bb_path.MustNewComponent(name))
			require.NoError(t, err)
			_, leaf := child.GetPair()
			require.Equal(t, virtual.StatusOK, leaf.Link())
			require.NoError(t, staging.RemoveAll(bb_path.MustNewComponent(name)))
			return leaf
		}

		fileName := bb_path.MustNewComponent("Input.txt")
		oldContents := bytes.Repeat([]byte("old contents\n"), 10000)

		for retainName, retain := range map[string]func(m *mappedFile){
			"FileAndMapping": func(m *mappedFile) {},
			"File":           func(m *mappedFile) { m.unmap() },
			"Mapping":        func(m *mappedFile) { m.closeFile() },
			"Nothing": func(m *mappedFile) {
				m.unmap()
				m.closeFile()
			},
		} {
			for replaceName, replace := range map[string]func(t *testing.T, buildDirectoryName bb_path.Component, children map[bb_path.Component]virtual.InitialChild){
				"Overwrite": func(t *testing.T, buildDirectoryName bb_path.Component, children map[bb_path.Component]virtual.InitialChild) {
					buildDirectory, err := rootDir.CreateAndEnterPrepopulatedDirectory(buildDirectoryName)
					require.NoError(t, err)
					require.NoError(t, buildDirectory.CreateChildren(children, true))
				},
				"RemoveFile": func(t *testing.T, buildDirectoryName bb_path.Component, children map[bb_path.Component]virtual.InitialChild) {
					buildDirectory, err := rootDir.CreateAndEnterPrepopulatedDirectory(buildDirectoryName)
					require.NoError(t, err)
					require.NoError(t, buildDirectory.RemoveAll(fileName))
					require.NoError(t, buildDirectory.CreateChildren(children, false))
				},
				"RemoveBuildDirectory": func(t *testing.T, buildDirectoryName bb_path.Component, children map[bb_path.Component]virtual.InitialChild) {
					require.NoError(t, rootDir.RemoveAll(buildDirectoryName))
					buildDirectory, err := rootDir.CreateAndEnterPrepopulatedDirectory(buildDirectoryName)
					require.NoError(t, err)
					require.NoError(t, buildDirectory.CreateChildren(children, false))
				},
			} {
				for sizeName, newContents := range map[string][]byte{
					"SameSize": bytes.Repeat([]byte("new contents\n"), 10000),
					"Smaller":  []byte("new contents\n"),
					"Larger":   bytes.Repeat([]byte("new contents\n"), 30000),
				} {
					t.Run(retainName+"/"+replaceName+"/"+sizeName, func(t *testing.T) {
						buildDirectoryName := bb_path.MustNewComponent(retainName + replaceName + sizeName)
						defer rootDir.RemoveAll(buildDirectoryName)
						buildDirectory, err := rootDir.CreateAndEnterPrepopulatedDirectory(buildDirectoryName)
						require.NoError(t, err)
						require.NoError(t, buildDirectory.CreateChildren(map[bb_path.Component]virtual.InitialChild{
							fileName: virtual.InitialChild{}.FromLeaf(newLeaf(oldContents)),
						}, false))

						// Let the first build action map the file.
						// The path uses different casing than the
						// directory entry, as names are case
						// insensitive.
						filePath := filepath.Join(vfsPath, buildDirectoryName.String(), "input.TXT")
						previous, err := mapFile(filePath)
						require.NoError(t, err)
						defer previous.closeFile()
						defer previous.unmap()
						contents, err := previous.contents()
						require.NoError(t, err)
						require.True(t, bytes.Equal(oldContents, contents), "Unexpected contents of the original file")
						retain(previous)

						replace(t, buildDirectoryName, map[bb_path.Component]virtual.InitialChild{
							fileName: virtual.InitialChild{}.FromLeaf(newLeaf(newContents)),
						})

						// The second build action must observe the new
						// contents.
						contents, err = readMappedFile(filePath)
						require.NoError(t, err)
						require.True(t, bytes.Equal(newContents, contents), "Mapping the file yielded stale contents")
						contents, err = os.ReadFile(filePath)
						require.NoError(t, err)
						require.True(t, bytes.Equal(newContents, contents), "Reading the file yielded stale contents")

						// The mapping of the first build action
						// should be unaffected.
						if previous.data != nil {
							contents, err := previous.contents()
							require.NoError(t, err)
							require.True(t, bytes.Equal(oldContents, contents), "Existing mapping no longer yields the original contents")
						}

						// Releasing the previous file must not cause
						// the new one to be removed.
						previous.unmap()
						previous.closeFile()
						contents, err = readMappedFile(filePath)
						require.NoError(t, err)
						require.True(t, bytes.Equal(newContents, contents), "New file was affected by releasing the previous one")
					})
				}
			}
		}
		return nil
	})
}
