package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// quotelessStub surrounds the declaration lines with realistic stub
// boilerplate, so tests also exercise that the extractor skips
// shebangs, comments, imports and function bodies.
const stubPreamble = `#!/usr/bin/env python3
# Copyright stuff

import os
import sys

`

const stubEpilogue = `

def _create_venv(runfiles_root, delete_dirs):
    rel_runfiles_venv = dirname(dirname(PYTHON_BINARY))
    python_exe_actual = find_binary(runfiles_root, PYTHON_BINARY_ACTUAL)
    return rel_runfiles_venv
`

func TestExtractPythonBinaries(t *testing.T) {
	t.Run("PythonBinarySingleQuoted", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(
			"PYTHON_BINARY = 'tools/python'\n",
		))
		require.Equal(t, "tools/python", pb)
		require.Equal(t, "", pba)
	})

	t.Run("PythonBinaryDoubleQuoted", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(
			`PYTHON_BINARY = "tools/python"` + "\n",
		))
		require.Equal(t, "tools/python", pb)
		require.Equal(t, "", pba)
	})

	t.Run("PythonBinaryActualSingleQuoted", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(
			"PYTHON_BINARY_ACTUAL = 'real/python3'\n",
		))
		require.Equal(t, "", pb)
		require.Equal(t, "real/python3", pba)
	})

	t.Run("PythonBinaryActualDoubleQuoted", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(
			`PYTHON_BINARY_ACTUAL = "real/python3"` + "\n",
		))
		require.Equal(t, "", pb)
		require.Equal(t, "real/python3", pba)
	})

	// Reproduces the original bug: in rules_python's recreate-venv
	// stub template PYTHON_BINARY (the non-executable marker) is
	// declared before PYTHON_BINARY_ACTUAL (the real interpreter).
	// The old first-match-wins regex returned PYTHON_BINARY and
	// discarded PYTHON_BINARY_ACTUAL. Both must be captured.
	t.Run("BothWithPythonBinaryFirst", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(stubPreamble +
			"PYTHON_BINARY = '_main/pkg/_foo.venv/bin/python3'\n" +
			`PYTHON_BINARY_ACTUAL = "real/python3"` + "\n" +
			stubEpilogue))
		require.Equal(t, "_main/pkg/_foo.venv/bin/python3", pb)
		require.Equal(t, "real/python3", pba)
	})

	t.Run("BothWithPythonBinaryActualFirst", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(stubPreamble +
			`PYTHON_BINARY_ACTUAL = "real/python3"` + "\n" +
			"PYTHON_BINARY = '_main/pkg/_foo.venv/bin/python3'\n" +
			stubEpilogue))
		require.Equal(t, "_main/pkg/_foo.venv/bin/python3", pb)
		require.Equal(t, "real/python3", pba)
	})

	// A commented-out declaration must not be matched: the regex is
	// anchored to the start of the line.
	t.Run("CommentedDeclarationsAreIgnored", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(stubPreamble +
			"# PYTHON_BINARY = 'ignored/python3'\n" +
			"# PYTHON_BINARY_ACTUAL = 'ignored/actual'\n" +
			"PYTHON_BINARY = 'tools/python3'\n" +
			stubEpilogue))
		require.Equal(t, "tools/python3", pb)
		require.Equal(t, "", pba)
	})

	// Duplicates keep the first occurrence, matching stub semantics.
	t.Run("DuplicateDeclarationsKeepFirst", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(
			"PYTHON_BINARY = 'first/python3'\n" +
				"PYTHON_BINARY = 'second/python3'\n" +
				"PYTHON_BINARY_ACTUAL = 'first_actual/python3'\n" +
				"PYTHON_BINARY_ACTUAL = 'second_actual/python3'\n",
		))
		require.Equal(t, "first/python3", pb)
		require.Equal(t, "first_actual/python3", pba)
	})

	t.Run("NoDeclaration", func(t *testing.T) {
		pb, pba := extractPythonBinaries(strings.NewReader(stubPreamble +
			stubEpilogue))
		require.Equal(t, "", pb)
		require.Equal(t, "", pba)
	})
}

func writeExecutable(t *testing.T, dir, relPath, contents string) {
	t.Helper()
	full := filepath.Join(dir, relPath)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(contents), 0o755))
}

// skipWithoutExecuteBit skips tests that depend on files being marked
// executable. Windows has no such permission bit. fake_python can't be
// used there in the first place, as it depends on execve().
func skipWithoutExecuteBit(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not have an execute permission bit")
	}
}

func TestSelectPythonBinary(t *testing.T) {
	t.Run("OnlyPythonBinary", func(t *testing.T) {
		got := selectPythonBinary(t.TempDir(), "tools/python3", "")
		require.Equal(t, "tools/python3", got)
	})

	t.Run("OnlyPythonBinaryActual", func(t *testing.T) {
		got := selectPythonBinary(t.TempDir(), "", "real/python3")
		require.Equal(t, "real/python3", got)
	})

	t.Run("BothEmptyReturnsEmpty", func(t *testing.T) {
		got := selectPythonBinary(t.TempDir(), "", "")
		require.Equal(t, "", got)
	})

	// Common (non-recreate) mode: PYTHON_BINARY is an executable
	// regular file inside runfiles. It must be preferred so that
	// fake_python keeps behaving as before for stubs that work today.
	t.Run("BothPythonBinaryExecutableFile", func(t *testing.T) {
		skipWithoutExecuteBit(t)
		dir := t.TempDir()
		writeExecutable(t, dir, "tools/python3", "#!/bin/sh\necho ok\n")
		got := selectPythonBinary(dir, "tools/python3", "real/python3")
		require.Equal(t, "tools/python3", got)
	})

	// Non-recreate mode where PYTHON_BINARY is an executable symlink
	// into the runfiles tree, the way rules_python sets it up when
	// venvs_use_declare_symlink is enabled.
	t.Run("BothPythonBinaryExecutableSymlink", func(t *testing.T) {
		skipWithoutExecuteBit(t)
		dir := t.TempDir()
		writeExecutable(t, dir, "real/python3", "#!/bin/sh\necho ok\n")
		require.NoError(t, os.Symlink("real/python3", filepath.Join(dir, "venv_python3")))
		got := selectPythonBinary(dir, "venv_python3", "real/python3")
		require.Equal(t, "venv_python3", got)
	})

	// Recreate-venv mode: PYTHON_BINARY is a present, non-executable
	// text marker file (content "actual:<path>"). Must fall back to
	// PYTHON_BINARY_ACTUAL.
	t.Run("BothPythonBinaryNonExecutableMarker", func(t *testing.T) {
		dir := t.TempDir()
		marker := filepath.Join(dir, "_main/pkg/toolchain/_foo.venv/bin/python3")
		require.NoError(t, os.MkdirAll(filepath.Dir(marker), 0o755))
		require.NoError(t, os.WriteFile(marker, []byte("actual:real/python3"), 0o644))
		got := selectPythonBinary(dir, "_main/pkg/toolchain/_foo.venv/bin/python3", "real/python3")
		require.Equal(t, "real/python3", got)
	})

	// Real rules_python recreate-venv builds do not ship the marker
	// into interpreter runfiles at all. os.Stat must fail and the
	// fallback to PYTHON_BINARY_ACTUAL must kick in.
	t.Run("BothPythonBinaryAbsent", func(t *testing.T) {
		dir := t.TempDir()
		got := selectPythonBinary(dir, "_main/pkg/_foo.venv/bin/python3", "real/python3")
		require.Equal(t, "real/python3", got)
	})

	// PYTHON_BINARY resolving to a directory must not be treated as
	// executable.
	t.Run("BothPythonBinaryIsDirectory", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "tools/python3"), 0o755))
		got := selectPythonBinary(dir, "tools/python3", "real/python3")
		require.Equal(t, "real/python3", got)
	})

	// A marker file whose bits happen to include an execute bit
	// (e.g. 0o755) is indistinguishable from an interpreter by stat
	// alone; fake_python honors the execute bit and returns it, the
	// same way it would for a real interpreter. This documents the
	// chosen design: the decision is based on the file's permission
	// bits, not on parsing the marker content.
	t.Run("BothPythonBinaryExecutableMarkerKept", func(t *testing.T) {
		skipWithoutExecuteBit(t)
		dir := t.TempDir()
		marker := filepath.Join(dir, "venv/bin/python3")
		require.NoError(t, os.MkdirAll(filepath.Dir(marker), 0o755))
		require.NoError(t, os.WriteFile(marker, []byte("actual:real/python3"), 0o755))
		got := selectPythonBinary(dir, "venv/bin/python3", "real/python3")
		require.Equal(t, "venv/bin/python3", got)
	})
}
