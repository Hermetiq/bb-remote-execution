#!/usr/bin/env bash
# Sign the public images that promote-release-images.sh published, with the
# same key as Hermetiq's other public images. Can be run again if it fails
# halfway: images that have a valid signature are skipped.
set -euo pipefail
# shellcheck source=.buildkite/scripts/lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

KMS_KEY="${KMS_KEY:-gcpkms://projects/hermetiq-cloud/locations/us/keyRings/hermetiq-artifact-signing/cryptoKeys/container-images/versions/1}"
COSIGN_VERSION="2.4.3"
COSIGN_SHA256="caaad125acef1cb81d58dcdc454a1e429d09a750d1e9e2b3ed1aed8964454708"

require_release_build

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT
export DOCKER_CONFIG="${tmpdir}/docker"
mkdir -m 700 "${DOCKER_CONFIG}"

if [[ -z "${COSIGN:-}" ]]; then
  COSIGN="${tmpdir}/cosign"
  curl -fsSL "https://github.com/sigstore/cosign/releases/download/v${COSIGN_VERSION}/cosign-linux-amd64" -o "${COSIGN}"
  echo "${COSIGN_SHA256}  ${COSIGN}" | sha256sum -c -
  chmod 700 "${COSIGN}"
fi

# Buildkite's OIDC tokens expire after a few minutes. cosign reads the token
# from the file that the gcp-workload-identity-federation plugin wrote, so
# replace it before each use.
refresh_oidc_token() {
  local credentials="${GOOGLE_APPLICATION_CREDENTIALS:-}" audience file token
  [[ -f "${credentials}" ]] || return 0
  audience="$(jq -r '.audience // ""' "${credentials}")"
  file="$(jq -r '.credential_source.file // ""' "${credentials}")"
  [[ -n "${audience}" && -n "${file}" ]] || die "the step's credentials don't have an audience and token file"
  token="$(buildkite-agent oidc request-token --audience "${audience}")"
  [[ -n "${token}" ]] || die "Buildkite returned an empty OIDC token"
  printf '%s' "${token}" > "${file}"
}

refresh_oidc_token
registry_login "${PUBLIC_REPOSITORY}"

mkdir -p artifacts
values="artifacts/buildbarn-image-values.yaml"
{
  echo "# Hermetiq's Buildbarn images ${RELEASE_VERSION}, built from"
  echo "# bb-remote-execution ${BUILDKITE_COMMIT}. Use them together."
  echo "images:"
} > "${values}"

for component in "${COMPONENTS[@]}"; do
  public="${PUBLIC_REPOSITORY}/${component}:${RELEASE_VERSION}"
  digest="$(buildkite-agent meta-data get "release-image-digest-${component}")"
  [[ "$(image_digest "${public}")" == "${digest}" ]] || die "${public} isn't the image that was promoted (${digest})"
  # Sign the digest, as a tag could refer to another image by the time it is
  # resolved.
  reference="${PUBLIC_REPOSITORY}/${component}@${digest}"
  echo "+++ :closed_lock_with_key: ${public}"
  refresh_oidc_token
  if ! "${COSIGN}" verify --key "${KMS_KEY}" "${reference}" >/dev/null 2>&1; then
    "${COSIGN}" sign --yes --key "${KMS_KEY}" "${reference}"
    refresh_oidc_token
    "${COSIGN}" verify --key "${KMS_KEY}" "${reference}" >/dev/null
  fi

  case "${component}" in
    bb-runner-installer) name="runnerInstaller" ;;
    *) name="${component#bb-}" ;;
  esac
  printf '  %s:\n    repository: %s\n    tag: "%s"\n    digest: "%s"\n' \
    "${name}" "${PUBLIC_REPOSITORY}/${component}" "${RELEASE_VERSION}" "${digest}" >> "${values}"
done

buildkite-agent artifact upload "${values}"
buildkite-agent annotate --style success --context "release-images" \
  "### :closed_lock_with_key: Released ${RELEASE_VERSION}

Values for the buildbarn chart ([download](artifact://${values})):

\`\`\`yaml
$(cat "${values}")
\`\`\`"
