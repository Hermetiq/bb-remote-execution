#!/usr/bin/env bash
# Copy the images that this build pushed to the private repository to the
# public one, as :$RELEASE_VERSION. Nothing is rebuilt: the digests stay the
# same. Can be run again if it fails halfway.
set -euo pipefail
# shellcheck source=.buildkite/scripts/lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

require_release_build
tag="$(commit_tag)"

DOCKER_CONFIG="$(mktemp -d)"
export DOCKER_CONFIG
trap 'rm -rf "${DOCKER_CONFIG}"' EXIT
echo "--- :gcloud: docker login"
registry_login "${PRIVATE_REPOSITORY}" "${PUBLIC_REPOSITORY}"

# Check all images before publishing any, as public tags can't be moved or
# taken back.
echo "--- :mag: check the images"
digests=()
for component in "${COMPONENTS[@]}"; do
  digest="$(image_digest "${PRIVATE_REPOSITORY}/${component}:${tag}")"
  [[ -n "${digest}" ]] || die "${component}:${tag} is not in the private repository"
  existing="$(image_digest "${PUBLIC_REPOSITORY}/${component}:${RELEASE_VERSION}")"
  [[ -z "${existing}" || "${existing}" == "${digest}" ]] ||
    die "${component}:${RELEASE_VERSION} has been released already, from another build: ${existing}. Use a new version."
  digests+=("${digest}")
done

for i in "${!COMPONENTS[@]}"; do
  component="${COMPONENTS[$i]}"
  digest="${digests[$i]}"
  public="${PUBLIC_REPOSITORY}/${component}:${RELEASE_VERSION}"
  echo "+++ :docker: ${public}"
  if [[ -z "$(image_digest "${public}")" ]]; then
    docker buildx imagetools create --tag "${public}" "${PRIVATE_REPOSITORY}/${component}@${digest}"
  fi
  actual="$(image_digest "${public}")"
  [[ "${actual}" == "${digest}" ]] || die "${public} has digest '${actual}' instead of ${digest}"
  buildkite-agent meta-data set "release-image-digest-${component}" "${digest}"
done
