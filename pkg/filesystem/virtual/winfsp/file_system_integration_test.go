//go:build windows
// +build windows

package winfsp_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"testing"
	"unsafe"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	virtual_configuration "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/configuration"
	virtual_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bb_filesystem "github.com/buildbarn/bb-storage/pkg/filesystem"
	bb_path "github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"
	ffi "github.com/winfsp/go-winfsp"

	"golang.org/x/sys/windows"
)

func findFreeDriveLetter() (string, error) {
	for letter := 'Z'; letter >= 'A'; letter-- {
		if _, err := os.Stat(fmt.Sprintf("%c:\\", letter)); err != nil {
			// Drive appears to be free.
			return string(letter), nil
		}
	}
	return "", fmt.Errorf("no free drive letters available")
}

func createWinFSPForTest(t *testing.T, terminationGroup program.Group, caseSensitive bool) (string, blockdevice.BlockDevice, virtual_configuration.Mount, virtual.PrepopulatedDirectory, virtual.SymlinkFactory) {
	return createWinFSPWithAttributesForTest(t, terminationGroup, caseSensitive, func(requested virtual.AttributesMask, attributes *virtual.Attributes) {})
}

func createWinFSPWithAttributesForTest(t *testing.T, terminationGroup program.Group, caseSensitive bool, defaultAttributesSetter virtual.DefaultAttributesSetter) (string, blockdevice.BlockDevice, virtual_configuration.Mount, virtual.PrepopulatedDirectory, virtual.SymlinkFactory) {
	// We can't run winfsp-tests at a directory path due to
	// https://github.com/winfsp/winfsp/issues/279. Instead find a free drive
	// letter and run it there instead.
	drive, err := findFreeDriveLetter()
	require.NoError(t, err, "Failed to find free drive letter")
	vfsPath := fmt.Sprintf(`%s:`, drive)

	// Create a WinFSP mount.
	mount, handleAllocator, err := virtual_configuration.NewMountFromConfiguration(
		&virtual_pb.MountConfiguration{
			MountPath: vfsPath,
			Backend:   &virtual_pb.MountConfiguration_Winfsp{},
		},
		"winfsp_integration_test",
		/* rootDirectory = */ virtual_configuration.LongAttributeCaching,
		/* childDirectories = */ virtual_configuration.LongAttributeCaching,
		/* leaves = */ virtual_configuration.NoAttributeCaching,
		caseSensitive,
	)
	require.NoError(t, err, "Failed to create WinFSP mount")

	// Create a block device to store new files.
	bd, sectorSizeBytes, sectorCount, err := blockdevice.NewBlockDeviceFromFile(
		path.Join(t.TempDir(), "block_device"),
		10*1024*1024, // 10 MiB
		false,
	)
	require.NoError(t, err, "Failed to create block device")

	normalizer := virtual.CaseInsensitiveComponentNormalizer
	if caseSensitive {
		normalizer = virtual.CaseSensitiveComponentNormalizer
	}

	// Create a virtual directory to hold new files.
	symlinkFactory := virtual.NewHandleAllocatingSymlinkFactory(
		virtual.NewBaseSymlinkFactory(defaultAttributesSetter),
		handleAllocator.New(),
		bb_path.LocalFormat,
	)
	rootDir := virtual.NewInMemoryPrepopulatedDirectory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				pool.NewBlockDeviceBackedFilePool(
					bd,
					pool.NewBitmapSectorAllocator(uint32(sectorCount)),
					sectorSizeBytes,
				),
				util.DefaultErrorLogger,
				defaultAttributesSetter,
				virtual.NoNamedAttributesFactory,
			),
			handleAllocator,
		),
		symlinkFactory,
		util.DefaultErrorLogger,
		handleAllocator,
		sort.Sort,
		func(s string) bool { return false },
		clock.SystemClock,
		normalizer,
		defaultAttributesSetter,
		virtual.NoNamedAttributesFactory,
	)

	return vfsPath, bd, mount, rootDir, symlinkFactory
}

func createWinFSPMountForTest(t *testing.T, terminationGroup program.Group, caseSensitive bool) (string, blockdevice.BlockDevice) {
	vfsPath, bd, mount, rootDir, _ := createWinFSPForTest(t, terminationGroup, caseSensitive)
	err := mount.Expose(terminationGroup, rootDir)
	require.NoError(t, err, "Failed to expose mount point")
	return vfsPath, bd
}

func runWinFSPTests(t *testing.T, terminationGroup program.Group, caseSensitive bool, testArgs []string) {
	vfsPath, bd := createWinFSPMountForTest(t, terminationGroup, caseSensitive)
	defer bd.Close()

	winfspTestBinary, err := runfiles.Rlocation("com_github_winfsp_winfsp_tests/winfsp-tests-x64.exe")
	if err != nil {
		require.NoError(t, err, "Failed to locate WinFSP test binary in runfiles")
	}

	// Execute WinFSP tests
	cmd := exec.Command(
		winfspTestBinary,
		append(
			testArgs,
			"--external",
			"--resilient",
			// The archive attribute is unsupported.
			"-create_fileattr_test",
			// PoolBackedFileAllocator doesn't support read-only mode.
			"-create_readonlydir_test",
			// We don't support setting file's allocation sizes.
			"-create_allocation_test",
			// Unsupported reparse point kinds.
			"-reparse_guid_test",
			"-reparse_nfs_test",
			// Requires tracking creation time.
			"-getfileinfo_test",
			// Requires stream features.
			"-stream*",
			// Require more fine grained permissions
			"-create_notraverse_test",
			"-create_backup_test",
			"-create_restore_test",
			"-getfileattr_test",
			"-setfileinfo_test",
			"-delete_access_test",
			"-setsecurity_test",
		)...,
	)
	cmd.Dir = vfsPath

	// Update PATH to include WinFSP install directory so that winfsp-tests
	// can find the dll.
	winfspInstallDir, err := ffi.BinPath()
	require.NoError(t, err, "Could not locate WinFSP install directory")

	env := os.Environ()
	pathUpdated := false
	for i, envVar := range env {
		if strings.HasPrefix(strings.ToUpper(envVar), "PATH=") {
			env[i] = envVar + ";" + winfspInstallDir
			pathUpdated = true
			break
		}
	}
	if !pathUpdated {
		env = append(env, "PATH="+winfspInstallDir)
	}
	cmd.Env = env

	output, err := cmd.CombinedOutput()
	t.Logf("WinFSP test output:\n%s", string(output))
	require.NoError(t, err, "WinFSP test binary failed")
}

func TestWinFSPIntegration(t *testing.T) {
	t.Run("CaseInsensitive", func(t *testing.T) {
		program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			runWinFSPTests(t, dependenciesGroup, false, []string{
				"--case-insensitive",
				"--case-insensitive-cmp",
				// Requires a case insensitive but case preserving FS.
				"-getfileinfo_name_test",
			})
			return nil
		})
	})

	t.Run("CaseSensitive", func(t *testing.T) {
		program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			runWinFSPTests(t, dependenciesGroup, true, []string{
				// Requires a case insensitive FS.
				"-getfileinfo_name_test",
			})
			return nil
		})
	})
}

func TestWinFSPFileSystemSetSecurity(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd := createWinFSPMountForTest(t, dependenciesGroup, false)
		defer bd.Close()

		testDir := filepath.Join(vfsPath, "security_test_dir")
		err := os.Mkdir(testDir, 0o755)
		require.NoError(t, err)

		testFile := filepath.Join(vfsPath, "security_test_file.txt")
		f, err := os.Create(testFile)
		require.NoError(t, err)
		_, err = f.WriteString("test content")
		require.NoError(t, err)
		f.Close()

		testOwnerFile := filepath.Join(vfsPath, "security_test_owner_file.txt")
		f, err = os.Create(testOwnerFile)
		require.NoError(t, err)
		f.Close()

		t.Run("SetSecurityOnFile", func(t *testing.T) {
			testFileUtf16, err := windows.UTF16FromString(testFile)
			require.NoError(t, err)

			h, err := windows.CreateFile(
				&testFileUtf16[0],
				windows.READ_CONTROL|windows.WRITE_DAC|windows.WRITE_OWNER,
				windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
				nil,
				windows.OPEN_EXISTING,
				0,
				0,
			)
			require.NoError(t, err, "Failed to open test file")
			defer windows.Close(h)

			sd, err := windows.GetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
			)
			require.NoError(t, err)

			dacl, _, err := sd.DACL()
			require.NoError(t, err)
			err = windows.SetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
				nil,
				nil,
				dacl,
				nil,
			)
			require.NoError(t, err)
		})

		t.Run("SetSecurityOnDirectory", func(t *testing.T) {
			testDirUtf16, err := windows.UTF16FromString(testDir)
			require.NoError(t, err)

			h, err := windows.CreateFile(
				&testDirUtf16[0],
				windows.READ_CONTROL|windows.WRITE_DAC|windows.WRITE_OWNER,
				windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
				nil,
				windows.OPEN_EXISTING,
				windows.FILE_FLAG_BACKUP_SEMANTICS,
				0,
			)
			require.NoError(t, err)
			defer windows.Close(h)

			sd, err := windows.GetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
			)
			require.NoError(t, err)

			dacl, _, err := sd.DACL()
			require.NoError(t, err)

			err = windows.SetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
				nil,
				nil,
				dacl,
				nil,
			)
			require.NoError(t, err)
		})

		t.Run("SetSecurityWithSimpleDACL", func(t *testing.T) {
			testFileUtf16, err := windows.UTF16FromString(testFile)
			require.NoError(t, err)

			h, err := windows.CreateFile(
				&testFileUtf16[0],
				windows.READ_CONTROL|windows.WRITE_DAC|windows.WRITE_OWNER,
				windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
				nil,
				windows.OPEN_EXISTING,
				0,
				0,
			)
			require.NoError(t, err, "Failed to open test file")
			defer windows.Close(h)

			// Create a simple security descriptor with everyone having
			// read access.
			everyoneSid, err := windows.CreateWellKnownSid(windows.WinWorldSid)
			require.NoError(t, err, "Failed to create Everyone SID")

			aclEntries := []windows.EXPLICIT_ACCESS{
				{
					AccessPermissions: windows.FILE_READ_DATA | windows.FILE_READ_ATTRIBUTES,
					AccessMode:        windows.GRANT_ACCESS,
					Inheritance:       windows.NO_INHERITANCE,
					Trustee: windows.TRUSTEE{
						TrusteeForm:  windows.TRUSTEE_IS_SID,
						TrusteeValue: windows.TrusteeValueFromSID(everyoneSid),
					},
				},
			}

			dacl, err := windows.ACLFromEntries(aclEntries, nil)
			require.NoError(t, err)

			err = windows.SetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
				nil,
				nil,
				dacl,
				nil,
			)
			require.NoError(t, err)

			newSd, err := windows.GetSecurityInfo(
				h,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION,
			)
			require.NoError(t, err)

			newDacl, _, err := newSd.DACL()
			require.NoError(t, err)
			require.NotNil(t, newDacl)
		})

		return nil
	})
}

func TestWinFSPFileSystemWithOwnerIDs(t *testing.T) {
	require.NoError(t, ffi.LoadWinFSP())
	token := windows.GetCurrentProcessToken()
	user, err := token.GetTokenUser()
	require.NoError(t, err)
	uid, err := ffi.PosixMapSidToUid(user.User.Sid)
	require.NoError(t, err)
	primaryGroup, err := token.GetTokenPrimaryGroup()
	require.NoError(t, err)
	gid, err := ffi.PosixMapSidToUid(primaryGroup.PrimaryGroup)
	require.NoError(t, err)

	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		// Emulate what bb-worker does by setting the uid and gid.
		vfsPath, bd, mount, rootDir, _ := createWinFSPWithAttributesForTest(t, dependenciesGroup, false, func(requested virtual.AttributesMask, attributes *virtual.Attributes) {
			attributes.SetOwnerUserID(uid)
			attributes.SetOwnerGroupID(gid)
		})
		defer bd.Close()
		require.NoError(t, mount.Expose(dependenciesGroup, rootDir))

		t.Run("OverwriteExistingFile", func(t *testing.T) {
			testFile := filepath.Join(vfsPath, "overwrite.txt")
			require.NoError(t, os.WriteFile(testFile, []byte("old contents"), 0o644))

			// CREATE_ALWAYS on an existing file.
			testFileUTF16, err := windows.UTF16PtrFromString(testFile)
			require.NoError(t, err)
			h, err := windows.CreateFile(testFileUTF16, windows.GENERIC_WRITE, 0, nil, windows.CREATE_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL, 0)
			require.NoError(t, err)
			require.NoError(t, windows.Close(h))

			info, err := os.Stat(testFile)
			require.NoError(t, err)
			require.Equal(t, int64(0), info.Size())
		})

		t.Run("SetSecurityChangesPermissions", func(t *testing.T) {
			// Replacing only the DACL should leave the owner and group
			// unchanged which should therefore succeed. The pool-backed
			// files used in this test track only whether they are executable,
			// so we modify that.
			name := "executable.txt"
			testFile := filepath.Join(vfsPath, name)
			require.NoError(t, os.WriteFile(testFile, []byte("contents"), 0o644))
			getPermissions := func() virtual.Permissions {
				var attributes virtual.Attributes
				_, s := rootDir.VirtualLookup(ctx, bb_path.MustNewComponent(name), virtual.AttributesMaskPermissions, &attributes)
				require.Equal(t, virtual.StatusOK, s)
				permissions, ok := attributes.GetPermissions()
				require.True(t, ok)
				return permissions
			}
			require.NotZero(t, getPermissions()&virtual.PermissionsExecute)

			everyoneSid, err := windows.CreateWellKnownSid(windows.WinWorldSid)
			require.NoError(t, err)
			dacl, err := windows.ACLFromEntries([]windows.EXPLICIT_ACCESS{{
				AccessPermissions: windows.FILE_GENERIC_READ,
				AccessMode:        windows.GRANT_ACCESS,
				Inheritance:       windows.NO_INHERITANCE,
				Trustee: windows.TRUSTEE{
					TrusteeForm:  windows.TRUSTEE_IS_SID,
					TrusteeValue: windows.TrusteeValueFromSID(everyoneSid),
				},
			}}, nil)
			require.NoError(t, err)
			require.NoError(t, windows.SetNamedSecurityInfo(testFile, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION, nil, nil, dacl, nil))
			require.Zero(t, getPermissions()&virtual.PermissionsExecute)
		})

		return nil
	})
}

func TestWinFSPFileSystemGetSecurityByNameIntegration(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd := createWinFSPMountForTest(t, dependenciesGroup, false)
		defer bd.Close()

		testFile := filepath.Join(vfsPath, "security_test_file.txt")
		f, err := os.Create(testFile)
		require.NoError(t, err)
		f.Close()

		testDir := filepath.Join(vfsPath, "security_test_dir")
		err = os.Mkdir(testDir, 0o755)
		require.NoError(t, err)

		symlinkTarget := filepath.Join(vfsPath, "symlink_target.txt")
		f, err = os.Create(symlinkTarget)
		require.NoError(t, err)
		f.Close()

		testSymlink := filepath.Join(vfsPath, "test_symlink.txt")
		err = os.Symlink(symlinkTarget, testSymlink)
		require.NoError(t, err)

		t.Run("GetSecurityByNameOnFile", func(t *testing.T) {
			sd, err := windows.GetNamedSecurityInfo(
				testFile,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION|windows.OWNER_SECURITY_INFORMATION|windows.GROUP_SECURITY_INFORMATION,
			)
			require.NoError(t, err)
			require.NotNil(t, sd)
		})

		t.Run("GetSecurityByNameOnDirectory", func(t *testing.T) {
			// Get security info using Windows API
			sd, err := windows.GetNamedSecurityInfo(
				testDir,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION|windows.OWNER_SECURITY_INFORMATION|windows.GROUP_SECURITY_INFORMATION,
			)
			require.NoError(t, err)
			require.NotNil(t, sd)
		})

		t.Run("GetSecurityByNameOnSymlink", func(t *testing.T) {
			// Get security info for the symlink
			sd, err := windows.GetNamedSecurityInfo(
				testSymlink,
				windows.SE_FILE_OBJECT,
				windows.DACL_SECURITY_INFORMATION|windows.OWNER_SECURITY_INFORMATION|windows.GROUP_SECURITY_INFORMATION,
			)
			require.NoError(t, err)
			require.NotNil(t, sd)
		})

		return nil
	})
}

func TestWinFSPFileSystemReadWriteSymlinkIntegration(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd := createWinFSPMountForTest(t, dependenciesGroup, false)
		defer bd.Close()

		require.NoError(t, os.WriteFile(filepath.Join(vfsPath, "symlink_target.txt"), []byte("Hello"), 0o644))
		testSymlink := filepath.Join(vfsPath, "test_symlink.txt")
		require.NoError(t, os.Symlink("symlink_target.txt", testSymlink))

		// Open the symlink itself, as opposed to its target.
		openSymlink := func(t *testing.T, access uint32) windows.Handle {
			name, err := windows.UTF16PtrFromString(testSymlink)
			require.NoError(t, err)
			handle, err := windows.CreateFile(
				name,
				access,
				windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
				nil,
				windows.OPEN_EXISTING,
				windows.FILE_FLAG_OPEN_REPARSE_POINT,
				0,
			)
			require.NoError(t, err)
			return handle
		}

		t.Run("Read", func(t *testing.T) {
			handle := openSymlink(t, windows.GENERIC_READ)
			defer windows.CloseHandle(handle)

			var n uint32
			err := windows.ReadFile(handle, make([]byte, 16), &n, nil)
			require.Equal(t, windows.ERROR_ACCESS_DENIED, err)
			require.Zero(t, n)
		})

		t.Run("Write", func(t *testing.T) {
			handle := openSymlink(t, windows.GENERIC_WRITE)
			defer windows.CloseHandle(handle)

			var n uint32
			err := windows.WriteFile(handle, []byte("Goodbye"), &n, nil)
			require.Equal(t, windows.ERROR_ACCESS_DENIED, err)
			require.Zero(t, n)
		})

		t.Run("Append", func(t *testing.T) {
			handle := openSymlink(t, windows.FILE_APPEND_DATA|windows.SYNCHRONIZE)
			defer windows.CloseHandle(handle)

			var n uint32
			err := windows.WriteFile(handle, []byte("Goodbye"), &n, nil)
			require.Equal(t, windows.ERROR_ACCESS_DENIED, err)
			require.Zero(t, n)
		})

		// The target should still be accessible through the symlink.
		data, err := os.ReadFile(testSymlink)
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), data)

		return nil
	})
}

func TestWinFSPFileSystemCasePreserving(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd := createWinFSPMountForTest(t, dependenciesGroup, false)
		defer bd.Close()

		t.Run("FileCreationAndAccess", func(t *testing.T) {
			originalFile := filepath.Join(vfsPath, "TestFile.txt")
			f, err := os.Create(originalFile)
			require.NoError(t, err)
			f.Close()

			for _, testPath := range []string{
				filepath.Join(vfsPath, "testfile.txt"),
				filepath.Join(vfsPath, "TESTFILE.TXT"),
				filepath.Join(vfsPath, "TestFile.txt"),
				filepath.Join(vfsPath, "testFILE.txt"),
			} {
				_, err := os.ReadFile(testPath)
				require.NoError(t, err, "Failed to read file using path: %s", testPath)
			}
		})

		t.Run("CaseInsensitiveCreateFail", func(t *testing.T) {
			originalFile := filepath.Join(vfsPath, "CaseTestFile.txt")
			f, err := os.OpenFile(originalFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
			require.NoError(t, err)
			f.Close()

			duplicateFile := filepath.Join(vfsPath, "casetestfile.txt")
			_, err = os.OpenFile(duplicateFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
			require.Error(t, err)

			err = os.Remove(filepath.Join(vfsPath, "CASETESTFILE.TXT"))
			require.NoError(t, err)

			_, err = os.Stat(originalFile)
			require.Error(t, err, "File should be deleted")
		})

		t.Run("CasePreservationInListing", func(t *testing.T) {
			items := []struct {
				name  string
				isDir bool
			}{
				{"MixedCaseFile.txt", false},
				{"UPPERCASE.TXT", false},
				{"lowercase.txt", false},
				{"MixedCaseDir", true},
				{"UPPERCASEDIR", true},
				{"lowercasedir", true},
			}

			for _, item := range items {
				fullPath := filepath.Join(vfsPath, item.name)
				if item.isDir {
					err := os.Mkdir(fullPath, 0o755)
					require.NoError(t, err)
				} else {
					f, err := os.Create(fullPath)
					require.NoError(t, err)
					f.Close()
				}
			}

			entries, err := os.ReadDir(vfsPath)
			require.NoError(t, err)

			foundNames := make([]string, 0, len(items))
			for _, entry := range entries {
				foundNames = append(foundNames, entry.Name())
			}
			for _, item := range items {
				require.Contains(t, foundNames, item.name)
			}
		})

		return nil
	})
}

// staticDirectoryWalker is a simple DirectoryWalker that returns a
// fixed Directory proto.
type staticDirectoryWalker struct {
	directory *remoteexecution.Directory
}

func (w *staticDirectoryWalker) GetDirectory(ctx context.Context) (*remoteexecution.Directory, error) {
	return w.directory, nil
}

func (staticDirectoryWalker) GetChild(d digest.Digest) cas.DirectoryWalker {
	return &staticDirectoryWalker{}
}

func (staticDirectoryWalker) GetDescription() string {
	return "static test directory"
}

func (staticDirectoryWalker) GetContainingDigest() digest.Digest {
	return digest.MustNewDigest("test", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
}

func TestWinFSPFileSystemStatFollowsSymlink(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd, mount, rootDir, symlinkFactory := createWinFSPForTest(t, dependenciesGroup, false)
		defer bd.Close()

		// Build a pnpm-style node_modules layout with chained
		// symlinks. Symlinks are created through the CAS
		// ingestion path (NewCASInitialContentsFetcher) so that
		// their UNIX-formatted targets from the REv2 proto are
		// normalized to native Windows format.
		digestFunction := digest.MustNewFunction("test", remoteexecution.DigestFunction_SHA256)
		noopFileReadMonitorFactory := virtual.FileReadMonitorFactory(
			func(name bb_path.Component) virtual.FileReadMonitor {
				return func() {}
			},
		)

		// Helper to create a chain of nested directories.
		mkdirs := func(parent virtual.PrepopulatedDirectory, names ...string) virtual.PrepopulatedDirectory {
			for _, name := range names {
				child, err := parent.CreateAndEnterPrepopulatedDirectory(bb_path.MustNewComponent(name))
				require.NoError(t, err)
				parent = child
			}
			return parent
		}

		// Helper to create symlink children via the CAS
		// ingestion path, so that UNIX-formatted targets from
		// the REv2 proto are normalized to native Windows format.
		addCASSymlinks := func(parent virtual.PrepopulatedDirectory, symlinks []*remoteexecution.SymlinkNode) {
			children, err := virtual.NewCASInitialContentsFetcher(
				ctx,
				&staticDirectoryWalker{directory: &remoteexecution.Directory{
					Symlinks: symlinks,
				}},
				nil, symlinkFactory, digestFunction,
			).FetchContents(noopFileReadMonitorFactory)
			require.NoError(t, err)
			require.NoError(t, parent.CreateChildren(children, false))
		}

		// store/pkg — the real directory.
		mkdirs(rootDir, "store", "pkg")

		addCASSymlinks(rootDir, []*remoteexecution.SymlinkNode{
			{Name: "store-link", Target: "store/pkg"},
		})

		nmDir := mkdirs(rootDir, "node_modules")
		innerNmDir := mkdirs(nmDir, ".pnpm", "pkg@1.0.0", "node_modules")
		addCASSymlinks(innerNmDir, []*remoteexecution.SymlinkNode{
			{Name: "pkg", Target: "../../../../store/pkg"},
		})
		addCASSymlinks(nmDir, []*remoteexecution.SymlinkNode{
			{Name: "pkg", Target: ".pnpm/pkg@1.0.0/node_modules/pkg"},
		})

		require.NoError(t, mount.Expose(dependenciesGroup, rootDir))

		// Write a file into the real directory after mounting.
		testContent := []byte(`{"name":"pkg"}`)
		require.NoError(t, os.WriteFile(
			filepath.Join(vfsPath, "store", "pkg", "package.json"),
			testContent, 0o644,
		))

		t.Run("SingleSymlink", func(t *testing.T) {
			singleSymlinkPath := filepath.Join(vfsPath, "store-link")
			info, err := os.Stat(singleSymlinkPath)
			require.NoError(t, err)
			require.True(t, info.IsDir())

			content, err := os.ReadFile(filepath.Join(singleSymlinkPath, "package.json"))
			require.NoError(t, err)
			require.Equal(t, testContent, content)
		})

		t.Run("ChainedSymlinks", func(t *testing.T) {
			symlinkPath := filepath.Join(vfsPath, "node_modules", "pkg")

			info, err := os.Lstat(symlinkPath)
			require.NoError(t, err)
			require.NotZero(t, info.Mode()&os.ModeSymlink)

			target, err := os.Readlink(symlinkPath)
			require.NoError(t, err)
			require.Equal(t, `.pnpm\pkg@1.0.0\node_modules\pkg`, target)

			info, err = os.Stat(symlinkPath)
			require.NoError(t, err)
			require.True(t, info.IsDir())

			content, err := os.ReadFile(filepath.Join(symlinkPath, "package.json"))
			require.NoError(t, err)
			require.Equal(t, testContent, content)

			entries, err := os.ReadDir(symlinkPath)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, "package.json", entries[0].Name())
		})

		return nil
	})
}

// This replicates what bb_runner does when it opens the WinFSP mount via
// filesystem.NewLocalDirectory and then enters subdirectories.
func TestWinFSPFileSystemCheckReadiness(t *testing.T) {
	program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		vfsPath, bd := createWinFSPMountForTest(t, dependenciesGroup, false)
		defer bd.Close()

		// Create the directory structure that the build executor
		// would create: <mount>/17/check_readiness
		slotDir := filepath.Join(vfsPath, "17")
		require.NoError(t, os.Mkdir(slotDir, 0o777))
		require.NoError(t, os.Mkdir(filepath.Join(slotDir, "check_readiness"), 0o777))

		dir, err := bb_filesystem.NewLocalDirectory(bb_path.LocalFormat.NewParser(vfsPath + `\`))
		require.NoError(t, err, "Failed to open WinFSP mount root via NewLocalDirectory")
		defer dir.Close()

		child, err := dir.EnterDirectory(bb_path.MustNewComponent("17"))
		require.NoError(t, err, "Failed to enter subdirectory '17'")
		defer child.Close()

		info, err := child.Lstat(bb_path.MustNewComponent("check_readiness"))
		require.NoError(t, err, "Failed to stat 'check_readiness'")
		require.True(t, info.Type() == bb_filesystem.FileTypeDirectory)

		return nil
	})
}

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
		0,
	)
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
			int(info.FileSizeHigh)<<32|int(info.FileSizeLow),
		),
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
