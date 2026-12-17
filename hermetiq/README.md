# Hermetiq fork of bb-remote-execution

This repository is Hermetiq's fork of
[buildbarn/bb-remote-execution](https://github.com/buildbarn/bb-remote-execution).
Fork-specific build and CI files are kept apart from upstream's (this
directory and `.buildkite/`), so that merging upstream rarely conflicts.

## Images

The Buildkite pipeline in `.buildkite/pipeline.yml` (slug
`bb-remote-execution`) tests every non-tag build. On merges to `main` it also
pushes these images to our private registry:

```
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-storage:<YYYYMMDDThhmmssZ>-<commit>
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-scheduler:<YYYYMMDDThhmmssZ>-<commit>
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-worker:<YYYYMMDDThhmmssZ>-<commit>
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-runner-installer:<YYYYMMDDThhmmssZ>-<commit>
```

The tags have the same form as upstream's `ghcr.io/buildbarn` tags. The build
annotations show the tags and digests to use in the buildbarn chart's values.

All of them use [Hermetiq's fork of
bb-storage](https://github.com/Hermetiq/bb-storage), at the commit set in
`MODULE.bazel`. The bb-storage image is built from that commit. The scheduler and
workers have to place blobs the same way as storage and its frontends, so deploy
the images of one build together; they have the same tag. To ship a change to
bb-storage, update that commit.

### Public releases

Start a build of `main` in Buildkite's UI, with this environment variable:

```
RELEASE_VERSION=vX.Y.Z
```

It runs the tests, builds the commit's images, copies them to the public
registry and signs them:

```
us-docker.pkg.dev/hermetiq-cloud/hermetiq-public/bb-storage:vX.Y.Z
us-docker.pkg.dev/hermetiq-cloud/hermetiq-public/bb-scheduler:vX.Y.Z
us-docker.pkg.dev/hermetiq-cloud/hermetiq-public/bb-worker:vX.Y.Z
us-docker.pkg.dev/hermetiq-cloud/hermetiq-public/bb-runner-installer:vX.Y.Z
```

The build's annotation has the values to use in the buildbarn chart. Public tags
can't be moved or reused: a failed step can be retried, but a different commit
needs a new version.

Two other forms publish images before version `X.Y.Z` is final. They are public and
signed as well:

- `vX.Y.Z-beta.N`, such as `v1.2.0-beta.1`, for images that customers may try.
- `vX.Y.Z-NNN`, such as `v1.2.0-001`, for our own tests.

Upstream's GitHub Actions workflows in `.github/` also publish images and tag
releases. Those steps are skipped in this fork; Buildkite publishes our images.

## Tests

| | Pull requests | Merges to `main` |
|---|---|---|
| Buildkite | Linux amd64 | Linux amd64 |
| GitHub Actions, tests | Linux amd64, Windows | Linux amd64, amd64-v3, 386, arm and arm64, macOS amd64 and arm64, FreeBSD, Windows |
| GitHub Actions, compile only | Linux arm64 | |

The workflows are generated. Change `tools/github_workflows/github_workflows.jsonnet`
and run `bazel run //:generate_workflows`.

GitHub has no FreeBSD machines. The tests for it are cross-compiled and run in a
virtual machine; see `tools/package_test.sh`.

## One-time setup

1. Provision the `bk-bb-remote-execution` service account and its Workload
   Identity Federation binding. Allow only `main` builds of the
   `bb-remote-execution` pipeline to impersonate it.
2. Provision the `bk-buildbarn-image-sign` service account, which may sign with
   the key of Hermetiq's public images. Allow only the `sign-release-images`
   step of `main` builds that were started in the UI to impersonate it. Do this
   before the first release: without it, images are published but not signed.
3. Create the Buildkite pipeline with the slug `bb-remote-execution` for
   `git@github.com:Hermetiq/bb-remote-execution.git`, with the usual
   `buildkite-agent pipeline upload` step.
4. Keep GitHub Actions enabled for the fork.

## Syncing with upstream

```
git fetch upstream
git checkout main
git merge upstream/main
git push origin main
```
