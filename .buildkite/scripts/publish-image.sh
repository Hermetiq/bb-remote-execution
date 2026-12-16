#!/usr/bin/env bash
# Usage: publish-image.sh <component>
#
# Builds an image from this commit and pushes it to Hermetiq's private
# Artifact Registry repository (//hermetiq:bb_*_container_push).
#
# bb-storage is built from a checkout of its own repository, at the commit that
# MODULE.bazel pins: it needs its own patches to its dependencies, which Bazel
# only applies if it is the main repository. Its image gets the same tag as the
# others, as they have to be used together.
#
# Runs on merges to main as bk-bb-remote-execution, whose credentials the
# gcp-workload-identity-federation plugin provides.
set -euo pipefail
# shellcheck source=.buildkite/scripts/lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

component="${1:-}"
[[ " ${COMPONENTS[*]} " == *" ${component} "* && -n "${component}" ]] ||
  { echo "usage: $0 <${COMPONENTS[*]}>" >&2; exit 2; }

tag="$(commit_tag)"
image="${PRIVATE_REPOSITORY}/${component}:${tag}"

# Keep registry credentials in a throwaway Docker configuration, so they
# don't outlive this job on the agent.
DOCKER_CONFIG="$(mktemp -d)"
export DOCKER_CONFIG
trap 'rm -rf "${DOCKER_CONFIG}"' EXIT

echo "--- :gcloud: docker login"
registry_login "${PRIVATE_REPOSITORY}"

export REGISTRY_DOCKER_CONFIG="${DOCKER_CONFIG}"
if [[ "${component}" == "bb-storage" ]]; then
  commit="$(bb_storage_commit)"
  checkout=".bkcache/bb-storage"
  echo "--- :git: check out bb-storage ${commit}"
  rm -rf "${checkout}"
  git init -q "${checkout}"
  git -C "${checkout}" fetch -q --depth=1 https://github.com/Hermetiq/bb-storage.git "${commit}"
  git -C "${checkout}" checkout -q --force --detach "${commit}"

  # Stamp the image with this repository's tag, instead of bb-storage's.
  printf 'echo "STABLE_BUILD_SCM_REVISION %s"\necho "STABLE_BUILD_SCM_TIMESTAMP %s"\n' \
    "${tag#*-}" "${tag%%-*}" > .bkcache/bb-storage-status.sh

  echo "+++ :bazel: push ${image}"
  BAZEL_WORKSPACE="${checkout}" bash .buildkite/scripts/bazel.sh \
    run --stamp --workspace_status_command="sh /bkcache/bb-storage-status.sh" \
    //cmd/bb_storage:bb_storage_container_push -- \
    -registry "${PRIVATE_REPOSITORY%%/*}" -repository "${PRIVATE_REPOSITORY#*/}/${component}"
else
  echo "+++ :bazel: push ${image}"
  bash .buildkite/scripts/bazel.sh run --stamp "//hermetiq:${component//-/_}_container_push"
fi

echo "--- :mag: verify ${image}"
# Fails if the stamped tag differs from the one computed above.
digest="$(image_digest "${image}")"
[[ -n "${digest}" ]] || die "${image} was not pushed"

echo "+++ :white_check_mark: pushed ${image}@${digest}"
buildkite-agent annotate --style success --context "${component}-image" \
  "### :package: ${component} \`${tag}\`
- \`${image}\`
- \`${digest}\`

Use this repository, tag and digest for ${component} in the buildbarn chart's values." || true
