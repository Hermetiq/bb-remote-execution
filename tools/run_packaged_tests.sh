#!/bin/sh
# Usage: run_packaged_tests.sh <directory>
#
# Runs all tests that were stored in a directory by package_test.sh.
failed=""
for test in "$1"/*/run.sh; do
  name="$(basename "$(dirname "${test}")")"
  TEST_TMPDIR="$(mktemp -d)"
  export TEST_TMPDIR
  if sh "${test}" > "${TEST_TMPDIR}.log" 2>&1; then
    echo "PASSED ${name}"
  else
    echo "FAILED ${name}"
    cat "${TEST_TMPDIR}.log"
    failed="${failed} ${name}"
  fi
  rm -rf "${TEST_TMPDIR}" "${TEST_TMPDIR}.log"
done
if [ -n "${failed}" ]; then
  echo "Failed tests:${failed}"
  exit 1
fi
