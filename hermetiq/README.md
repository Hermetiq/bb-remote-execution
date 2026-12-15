# Hermetiq fork of bb-remote-execution

This repository is Hermetiq's fork of
[buildbarn/bb-remote-execution](https://github.com/buildbarn/bb-remote-execution).
Fork-specific build and CI files are kept apart from upstream's (this
directory and `.buildkite/`), so that merging upstream rarely conflicts.

## Images

The Buildkite pipeline in `.buildkite/pipeline.yml` (slug
`bb-remote-execution`) tests every non-tag build. On merges to `main` it also
pushes the bb-scheduler and bb-worker images:

```
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-scheduler:<YYYYMMDDThhmmssZ>-<commit>
us-central1-docker.pkg.dev/hermetiq-cloud/cloud/bb-worker:<YYYYMMDDThhmmssZ>-<commit>
```

The tags have the same form as upstream's `ghcr.io/buildbarn` tags. The build
annotations show the tags and digests to use in the buildbarn chart's values.

Both images are built against [Hermetiq's fork of
bb-storage](https://github.com/Hermetiq/bb-storage), at the commit set in
`MODULE.bazel`. The scheduler and workers have to place blobs the same way as
the storage frontends, so update that commit when placement changes there.

Upstream's GitHub Actions workflows in `.github/` publish to
`ghcr.io/buildbarn` and tag releases. They can't publish from this fork, so
GitHub Actions should stay disabled for this repository.

## One-time setup

1. Provision the `bk-bb-remote-execution` service account and its Workload
   Identity Federation binding. Allow only `main` builds of the
   `bb-remote-execution` pipeline to impersonate it.
2. Create the Buildkite pipeline with the slug `bb-remote-execution` for
   `git@github.com:Hermetiq/bb-remote-execution.git`, with the usual
   `buildkite-agent pipeline upload` step.
3. Disable GitHub Actions for the fork.

## Syncing with upstream

```
git fetch upstream
git checkout main
git merge upstream/main
git push origin main
```
