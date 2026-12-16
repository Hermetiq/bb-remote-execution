#!/usr/bin/env bash
# Check early, before the tests and builds, that this build may be released.
set -euo pipefail
# shellcheck source=.buildkite/scripts/lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

require_release_build
git fetch -q --no-tags origin "+refs/heads/main:refs/remotes/origin/main"
git merge-base --is-ancestor HEAD refs/remotes/origin/main || die "commit ${BUILDKITE_COMMIT} is not on main"

# The public repository doesn't allow tags to be moved. It can be read without
# credentials.
for component in "${COMPONENTS[@]}"; do
  digest="$(image_digest "${PUBLIC_REPOSITORY}/${component}:${RELEASE_VERSION}")"
  if [[ -n "${digest}" ]]; then
    echo "${component}:${RELEASE_VERSION} exists already: this build can only finish releasing the same image"
  fi
done
echo "+++ :white_check_mark: releasing ${BUILDKITE_COMMIT} as ${RELEASE_VERSION}"
