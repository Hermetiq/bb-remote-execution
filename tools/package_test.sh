#!/bin/bash
# Usage: bazel test --run_under="${PWD}/tools/package_test.sh <directory>"
#                   --strategy=TestRunner=local --cache_test_results=no ...
#
# Instead of running tests, store them in a directory together with their
# runfiles and environment. This makes it possible to run them on a machine
# on which Bazel is not available, as long as the directory has the same path
# there. This can be done by invoking run_packaged_tests.sh.
set -euo pipefail

output="$1/$(echo "${TEST_TARGET}" | sed -e 's|^//||' -e 's|[^A-Za-z0-9_]|_|g')"
shift
mkdir -p "${output}"
cp -RL "${TEST_SRCDIR}" "${output}/runfiles"

{
  echo "cd '${output}/runfiles/${TEST_WORKSPACE}'"
  echo "export TEST_SRCDIR='${output}/runfiles' RUNFILES_DIR='${output}/runfiles'"
  echo "export TEST_WORKSPACE='${TEST_WORKSPACE}' TEST_TARGET='${TEST_TARGET}'"
  # Paths of executables that are provided through the 'env' attribute of
  # go_test(). These are relative to the runfiles directory.
  env | sed -n "s/^\([A-Z_]*_BINARY\)=\(.*\)$/export \1='\2'/p"
  printf 'exec'
  printf " '%s'" "$@"
  echo
} > "${output}/run.sh"
