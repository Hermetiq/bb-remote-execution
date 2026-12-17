local workflows_template = import 'tools/github_workflows/workflows_template.libsonnet';

local getWorkflows(crossPlatforms) = workflows_template.getWorkflows(
  [
    'bb_noop_worker',
    'bb_runner',
    'bb_scheduler',
    'bb_virtual_tmp',
    'bb_worker',
    'fake_python',
    'fake_xcrun',
  ],
  [
    'bb_noop_worker:bb_noop_worker',
    'bb_runner:bb_runner_bare',
    'bb_runner_installer:bb_runner_installer',
    'bb_scheduler:bb_scheduler',
    'bb_worker:bb_worker',
  ],
  [],
  [
    {
      name: 'Install WinFSP',
      run: 'choco install winfsp',
      'if': "matrix.host.platform_name == 'windows_amd64'",
    },
    {
      name: 'Execute WinFSP Integration Tests',
      run: 'bazel test --test_output=errors //pkg/filesystem/virtual/winfsp:file_system_integration_test',
      'if': "matrix.host.platform_name == 'windows_amd64'",
    },
  ],
  crossPlatforms=crossPlatforms,
);

local checkout = {
  name: 'Check out source code',
  uses: 'actions/checkout@v4',
};
local installBazel(platform) = {
  name: 'Installing Bazel',
  run: 'v=$(cat .bazelversion) && curl -fL https://github.com/bazelbuild/bazel/releases/download/${v}/bazel-${v}-%s > ~/bazel && chmod +x ~/bazel && echo ~ >> ${GITHUB_PATH}' % platform,
  shell: 'bash',
};
// Bazel's default test toolchain requires that the platform of the test is
// identical to that of the machine, even if it is compatible.
local bazelFlags(platform) = '--@bazel_tools//tools/test:incompatible_use_default_test_toolchain=False --platforms=@com_github_buildbarn_bb_storage//tools/platforms:' + platform;

// Runs all tests on machines of platforms that the template only
// cross-compiles.
local testOtherPlatforms = {
  name: 'test ${{ matrix.host.platform_name }}',
  'runs-on': '${{ matrix.host.os }}',
  permissions: { contents: 'read' },
  'timeout-minutes': 90,
  strategy: {
    // Show which of the platforms are affected by a failure.
    'fail-fast': false,
    matrix: {
      host: [
        { os: 'ubuntu-latest', bazel_platform: 'linux-x86_64', platform_name: 'linux_amd64_v3' },
        { os: 'ubuntu-24.04-arm', bazel_platform: 'linux-arm64', platform_name: 'linux_arm' },
        { os: 'ubuntu-24.04-arm', bazel_platform: 'linux-arm64', platform_name: 'linux_arm64' },
        { os: 'macos-latest', bazel_platform: 'darwin-arm64', platform_name: 'darwin_arm64' },
        { os: 'macos-15-intel', bazel_platform: 'darwin-x86_64', platform_name: 'darwin_amd64' },
      ],
    },
  },
  steps: [
    checkout,
    installBazel('${{ matrix.host.bazel_platform }}'),
    {
      name: 'Build and test',
      run: 'bazel test --test_output=errors %s //...' % bazelFlags('${{ matrix.host.platform_name }}'),
    },
  ],
};

// GitHub provides no machines running FreeBSD, and Bazel does not run on it.
// Cross-compile the tests and run them in a virtual machine.
local testFreeBSD = {
  name: 'test freebsd_amd64',
  'runs-on': 'ubuntu-latest',
  permissions: { contents: 'read' },
  'timeout-minutes': 90,
  steps: [
    checkout,
    installBazel('linux-x86_64'),
    {
      name: 'Build',
      run: 'bazel build %s //...' % bazelFlags('freebsd_amd64'),
    },
    {
      name: 'Package tests',
      run: |||
        bazel test %s \
            --run_under="${PWD}/tools/package_test.sh ${PWD}/packaged-tests" \
            --strategy=TestRunner=local --cache_test_results=no \
            $(bazel query 'kind("go_test rule", //...) except attr("tags", "manual", //...)')
      ||| % bazelFlags('freebsd_amd64'),
    },
    {
      name: 'Run tests',
      // v1.6.1
      uses: 'vmactions/freebsd-vm@ce0e1b31d546d0c27ad43c9ec18f10bca2487915',
      with: {
        release: '15.2',
        copyback: false,
        run: 'sh tools/run_packaged_tests.sh "${{ github.workspace }}/packaged-tests"',
      },
    },
  ],
};

{
  // Every change that is merged is tested on all platforms. The template
  // tests linux_386 on its linux_amd64 machine. Platforms that are tested by
  // the other jobs don't need to be cross-compiled.
  'main.yaml': getWorkflows(['linux_386'])['main.yaml'] {
    jobs+: {
      build_and_test+: { strategy+: { 'fail-fast': false } },
      test_other_platforms: testOtherPlatforms,
      test_freebsd: testFreeBSD,
    },
  },

  // Only use the platforms that are most likely to catch mistakes, so that
  // pull requests don't have to wait long.
  'pull-requests.yaml': getWorkflows(['linux_arm64'])['pull-requests.yaml'],
}
