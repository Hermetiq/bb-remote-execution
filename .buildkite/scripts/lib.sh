# shellcheck shell=bash
# Sourced by the other scripts in this directory.

# The images of one release. They are built from one commit, against the same
# bb-storage, and should be deployed together.
# shellcheck disable=SC2034
COMPONENTS=(bb-storage bb-scheduler bb-worker bb-runner-installer)

PRIVATE_REPOSITORY="${PRIVATE_REPOSITORY:-us-central1-docker.pkg.dev/hermetiq-cloud/cloud}"
PUBLIC_REPOSITORY="${PUBLIC_REPOSITORY:-us-docker.pkg.dev/hermetiq-cloud/hermetiq-public}"

die() {
  echo "$*" >&2
  exit 1
}

# The tag that tools/workspace-status.sh stamps into the push targets.
commit_tag() {
  local commit_time
  commit_time="$(git show -s --format=%ct HEAD)"
  echo "$(TZ=UTC date --date "@${commit_time}" +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)"
}

# Print the commit of bb-storage that MODULE.bazel builds against.
bb_storage_commit() {
  local commit
  commit="$(awk '
    /module_name = "com_github_buildbarn_bb_storage"/ { found = 1 }
    found && /commit = / { gsub(/[^0-9a-f]/, "", $3); print $3; exit }
  ' MODULE.bazel)"
  [[ "${commit}" =~ ^[0-9a-f]{40}$ ]] || die "could not find the bb-storage commit in MODULE.bazel"
  echo "${commit}"
}

# Print the digest of an image, or nothing if the tag doesn't exist. Any other
# failure is an error, so that an outage isn't mistaken for a missing tag.
image_digest() {
  local output digest
  if ! output="$(docker buildx imagetools inspect "$1" 2>&1)"; then
    if grep -qiE 'not found|manifest unknown|name unknown' <<<"${output}"; then
      return 0
    fi
    echo "could not inspect $1: ${output}" >&2
    return 1
  fi
  digest="$(sed -n 's/^Digest:[[:space:]]*//p' <<<"${output}")"
  if [[ ! "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "could not resolve the digest of $1" >&2
    return 1
  fi
  echo "${digest}"
}

# Print an access token for the service account that the step's
# gcp-workload-identity-federation plugin provides.
access_token() {
  docker run --rm \
    -v "${BUILDKITE_OIDC_TMPDIR:-/tmp}":"${BUILDKITE_OIDC_TMPDIR:-/tmp}" \
    -e GOOGLE_APPLICATION_CREDENTIALS \
    -e CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE \
    "${BOOTSTRAP_IMAGE:-google/cloud-sdk:slim}" gcloud auth print-access-token
}

# Log in to the registries of the given repositories, in DOCKER_CONFIG.
registry_login() {
  local token repository
  token="$(access_token)"
  for repository in "$@"; do
    printf '%s' "${token}" |
      docker login -u oauth2accesstoken --password-stdin "https://${repository%%/*}"
  done
}

# Refuse to release anything but a commit of main, in a build that someone
# started in Buildkite's UI. Only such builds can sign, so any other would
# publish images without a signature.
require_release_build() {
  [[ "${BUILDKITE_PULL_REQUEST:-false}" == "false" ]] || die "refusing to release a pull request build"
  [[ -z "${BUILDKITE_TAG:-}" ]] || die "refusing to release a tag build: start a build of main instead"
  [[ "${BUILDKITE_BRANCH:-}" == "main" ]] || die "refusing to release branch '${BUILDKITE_BRANCH:-}': only main can be released"
  [[ "${BUILDKITE_SOURCE:-}" == "ui" ]] ||
    die "refusing to release a build started by '${BUILDKITE_SOURCE:-}': start it in Buildkite's UI"
  [[ "${RELEASE_VERSION:-}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9]{3}|-beta\.[1-9][0-9]*)?$ ]] ||
    die "RELEASE_VERSION is '${RELEASE_VERSION:-}', but must have the form vX.Y.Z, vX.Y.Z-beta.N or vX.Y.Z-NNN"
  [[ "$(git rev-parse HEAD)" == "${BUILDKITE_COMMIT:?}" ]] || die "the checkout doesn't match the build's commit"
}
