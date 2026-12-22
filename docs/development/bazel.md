# Building with Bazel (work in progress)

NebulaStream moves from CMake and vcpkg to [Bazel](https://bazel.build). Bazel grows next to the CMake build, and
CMake stays the build of record until Bazel builds and tests everything.

## What Bazel builds today

Everything that the systests need, and their tests:

| Target | What it is |
|---|---|
| `//nes-systests/systest` | the systest runner with the embedded engine, all components and plugins |
| `//nes-common:all` (tests) | the unit tests of nes-common, one test per file |
| `//nes-<component>/...` (tests) | the unit tests of the components (from CMake's nes-unit-tests), one per CMake test |
| `//nes-coordinator/<crate>:<crate>_test`, `//nes-physical-operators/rust/cast-to-unix-timestamp:nes_rust_timestamp_test` | the tests of the Rust crates |
| `//nes-single-node-worker`, `//nes-frontend/nebucli:nes-cli`, `//nes-frontend/repl:nes-repl` | the worker, the CLI and the REPL |

Every systest file is a test of its own, `//nes-systests:<path without .test>`. Its groups (`# groups: [...]`) are its
tags. Only `--config=release` selects the tests of the group `large`. Their data (23.7 GB) is not in the repository,
Bazel downloads it. With `--config=remote`, the Buildbarn workers run the systests in parallel, and Bazel caches the
results:

```bash
bazel test --config=remote --config=release //nes-systests/...
bazel test --config=remote --config=release --test_tag_filters=Join //nes-systests/...
bazel test --config=remote --config=release //nes-systests:operator/join/FullOuterJoin
```

The log of each test is in `bazel-testlogs/nes-systests/<path>/test.outputs/`. The inference tests run `ovc`, OpenVINO's
model converter, from the pinned wheel of the images (`bazel/python`).

The bats tests of the CMake build (`add_e2e_test`) are `nes_bats_test` targets (`bazel/bats.bzl`), with bats, its
libraries and jq at the versions of the development image. Those that start Docker Compose stacks are tagged `docker`:
with `--config=remote` each runs in a Firecracker VM of Buildbarn with its own Docker daemon and without network
(`bazel/in_vm.sh`), otherwise with the Docker daemon of the machine that runs Bazel. The images they need (the runtime
image, Kafka, Mosquitto, ...) come from Bazel, not from a registry:

```bash
bazel test --config=remote --config=release //...                                  # all tests, Docker suites in VMs
bazel test --config=release --test_tag_filters=docker //...                       # the Docker suites, local Docker
```

The connection tests (nes-conn-test) are `nes_conn_test` targets of the connectors' packages (`bazel/conn_test.bzl`),
as `add_conn_test`: `conntest-<Name>-configs` runs like any test, the battery `conntest-<Name>` is tagged `docker` and
runs as the Docker suites do, with a runner image that Bazel builds. `//nes-conn-test:conntest-runner-tests` runs the runner's own tests with the Python packages of
`uv.lock`; after a change of `uv.lock`, export them again (the command is in `MODULE.bazel`).

The systest binary also runs on its own, from the repository root (it finds the test files and test data by relative
paths); its logs and result files go to `bazel-systest/`:

```bash
bazel build --config=release //nes-systests/systest
bazel-bin/nes-systests/systest/systest -t nes-systests/operator
```

## Use

Install [bazelisk](https://github.com/bazelbuild/bazelisk) as `bazel`. It downloads the Bazel version of
`.bazelversion`. Then:

```bash
bazel test //...                      # build everything, run all tests
bazel build //nes-common              # one target
bazel test --config=asan //nes-common:VersionTest   # a test under ASan
```

Bazel downloads every tool itself: clang (LLVM 22.1.2), the mold linker, a sysroot with glibc 2.28, the Rust nightly
and a JDK (for the ANTLR tool). It builds all libraries from source, the C++ standard library too (libc++, libc++abi and libunwind
of LLVM 22.1.8). The binaries run on every Linux with glibc 2.28 or newer (RHEL 8, Debian 10, Ubuntu 20.04). The host needs bazelisk and a shell, nothing else: builds do not depend on the host's compilers, libraries or
headers, so different machines can share a cache (`--disk_cache`, `--remote_cache`).

The build types and sanitizers of the CMake presets are configs (see `.bazelrc`):

| CMake | Bazel |
|---|---|
| `CMAKE_BUILD_TYPE=Debug` | (default) |
| `RelWithDebInfo`, `Release`, `Benchmark` | `--config=relwithdebinfo`, `--config=release`, `--config=benchmark` |
| `USE_SANITIZER=address`, `undefined`, `thread` | `--config=asan`, `--config=ubsan`, `--config=tsan` |
| `NES_LOG_LEVEL=...` | `--//bazel:log_level=...` |

`--config=benchmark` compiles NebulaStream's own C++ code for the CPU of the machine that runs Bazel, as CMake's
`-march=native`; third-party code keeps generic flags, as vcpkg's. The repository rule `bazel/native_cpu.bzl` writes
that CPU and its features as explicit flags, so remote workers compile for this CPU too, and a cache gives the objects
only to machines with the same flags. The benchmarks (tests) of this config run on this machine.

The sanitizers reach all C and C++ code, the libraries and libc++ included. Under ASan and TSan, Rust code is
instrumented too, with Rust's standard library built from source with the same sanitizer (as CMake's `-Zbuild-std`):
`bazel/rust_std.bzl` builds it from the nightly's `rust-src`, and `bazel/rust` has the toolchains that use it. The
tests use the CI's settings: the TSan suppressions of `.github/.env/tsan_suppressions.txt`, and no leak detection under
ASan. A test with a sanitizer report fails.

The sanitizers are configs, as CMake's `USE_SANITIZER`: `--config=asan`, `--config=tsan`, `--config=ubsan` (`.bazelrc`).
The CI builds them as RelWithDebInfo, so add `--config=relwithdebinfo`. Which tests run under which sanitizer in CI is
the test plan's decision (`bazel/ci/test_plan.yaml`, see "The test plan"):

```bash
bazel test --config=remote --config=tsan --config=relwithdebinfo //nes-nautilus/...
```

### The test plan

Configs (build type, sanitizer) are flags, test names stay as they are. Which tests run in which config in CI is the
test plan, `bazel/ci/test_plan.yaml`: per profile (`pr`, `nightly`) a list of entries, each a config and a query in
bazel query's language (tags, paths, `except`, `rdeps`). `bazel run //:ci -- <profile>` runs one `bazel test` per
entry and prints a summary, with the actions and tests that each entry took from the caches and those it ran again.
Every run is incremental, so only tests whose inputs changed run:

```bash
bazel run //:ci -- pr -- --config=remote          # the profile pr
bazel run //:ci -- pr --list                      # what each entry selects
bazel run //:ci -- nightly --only tsan -- --config=remote
```

Manual tests are never selected. `bazel/test_list.bzl` lists tests to skip (manual), slow tests (tag `slow`, timeout
`eternal`), flaky ones (retried) and long gtests that run in shards (`shard_count`: several processes in parallel, each
with every n-th test case); these lists apply in every config, the plan decides the rest.

A plan entry can also be a check: `check: format` runs `bazel run //:format` (`scripts/format.sh` with the build's
clang-format and rustfmt), `check: tidy` with a config `bazel run //:tidy -- --diff <base>`: every clang-tidy finding in
the files changed since the driver's `--base` (default `origin/main`). The profile `pr` has both, clang-tidy in debug.

An entry with `coverage: true` runs its tests with `bazel coverage`; the driver writes the report as the CI's coverage
(`bazel/tools/coverage.py`) next to the entry's output base (`<entry>.lcov`). In the profile `pr`, debug has coverage.

In GitHub Actions, `.github/workflows/bazel.yml` runs the test plan for every pull request on a self-hosted runner with
the label `buildbarn`, in Buildbarn's network (every action runs on Buildbarn): the profile `pr` (a chosen profile on
demand), with the pull request's base as `--base`. Failed tests' logs and debug's coverage report are artifacts of the
run; the report goes to Codecov with the flag `bazel` (apart from the CMake build's report), the lines per component
are in the job's summary.

The repository variable `BUILDBARN_ENDPOINT` overrides the frontend's address.

### Editors

CLion and IntelliJ read `.bazelproject`, the project view of their Bazel plugins: the directories to import, the
targets (all targets in these directories) and the flags of the sync (`--config=debug`). In a sync, the plugin builds
the targets with its own aspect and indexes the sources with Bazel's compile flags. To use it, import the project with
the Bazel plugin and select `.bazelproject` as the project view. Personal flags, for example `--config=remote`, go into
`user.bazelrc`, as for the command line.

clangd (VS Code and other editors) reads `compile_commands.json`. `bazel run //:compile_commands` writes it into the
checkout, with the commands of Bazel's compile actions (`bazel aquery`). The script first builds the generated headers
of the targets, so that clangd finds them. Run it again after a change to the BUILD files. It takes target patterns
(default `//...`) and, after a second `--`, the flags instead of `--config=debug`:

```bash
bazel run //:compile_commands
bazel run //:compile_commands -- //nes-sql-parser/... -- --config=remote --config=debug
```

The VS Code extension `vscode-bazel` does not read either file: it gives BUILD and Starlark support and commands to
build and test. For C++, use the clangd extension, with the clangd of the toolchain's version (`//bazel:clangd`):
`bazel run //:compile_commands` prints its path for the setting `clangd.path`.

### Platforms: x86_64 and aarch64

Bazel separates the machine that a build is for (the target, `--platforms`) from the machines that run its actions
(execution platforms, `bazel/platforms/BUILD.bazel`):

| | x86_64 | aarch64 |
|---|---|---|
| Targets | `linux_x86_64` (the default) | `linux_aarch64` (`--config=arm64`) |
| Execution platforms | the local machine; `remote_linux_x86_64` (`--config=remote`) | the local machine; `remote_linux_aarch64` (`--config=remote`) |

The toolchain exists for both kinds of machines (clang, the LLVM tools, mold, Rust): Bazel takes the one of the machine
that runs an action. A test runs on a machine with its target's CPU: locally if the machine has it, else on Buildbarn's
workers with `--config=remote`.

- On an x86_64 machine, `--config=arm64` cross-compiles. The tests of the build run with `--config=remote` only, on
  the ARM workers.
- On an aarch64 machine (e.g. a Linux VM on a Mac with Apple silicon), put `build --config=arm64` in `user.bazelrc`:
  everything builds and runs natively, also `bazel run //:format` and `//:tidy`. Without it, the build cross-compiles
  for x86_64, and its binaries and tools do not run on the machine.

The worker's images for amd64 and arm64 build without the config (a platform transition, `docker/BUILD.bazel`), so
that their load scripts run on the host, also on a Mac:

```bash
bazel run //docker:nes-single-node-worker_arm64_load    # load the arm64 image into Docker
bazel build //docker:nes-single-node-worker_arm64_tarball    # or: docker load < tarball
```

On aarch64, OpenVINO's CPU plugin uses ARM's Compute Library, compiled from source as part of OpenVINO's BUILD file.

Put personal settings (cache and download directories) in `user.bazelrc` in the repository root. Git ignores it.
For example:

```
common --repository_cache=/path/to/bazel-cache/repository
build --disk_cache=/path/to/bazel-cache/disk
```

## Layout

| File | Content |
|---|---|
| `MODULE.bazel` | the toolchains and all dependencies, with versions |
| `MODULE.bazel.lock`, `Cargo.lock` | the resolved versions; commit them |
| `.bazelrc` | the compiler flags and warnings of `CMakeLists.txt`, the configs |
| `bazel/` | build settings, `BuildInfo.hpp`, registries, the cxx bridge generator |
| `bazel/tools/` | the test plan's driver, BUILD files from the CMake build (`cmake_to_bazel.py`), coverage and clang-tidy |
| `third_party/` | build files of the libraries that the Bazel Central Registry does not have, or not as we need them |
| `bazel/sysroot.bzl` | the sysroot of the toolchain (glibc 2.28, conda-forge's packages) |
| `bazel/llvm_distribution.bzl` ([`llvm_archive.sh`](https://gist.github.com/ls-1801/a75ce5815e860e3af1b5d4d371caadf9)) | the toolchain's LLVM: clang, the binutils, compiler-rt and libunwind of both targets from LLVM's releases; clang-tidy, clangd, clang-format and LLVM's headers (for pass plugins) in a second archive |
| `third_party/libcxx` | libc++ and libc++abi from the LLVM sources, in every link |
| `bazel/mold.bzl` | mold, started with its own loader and libraries (`@mold_runtime`) |
| `<component>/BUILD.bazel` | the targets of a component |

## BUILD files from the CMake build

While both build systems exist, the BUILD files of the C++ components come from the CMake build:

```bash
mkdir -p cmake-build-release-libstdcxx-none/.cmake/api/v1/query && touch cmake-build-release-libstdcxx-none/.cmake/api/v1/query/codemodel-v2
cmake --preset nes-release-libstdcxx-none                       # writes the target graph
python3 bazel/tools/cmake_to_bazel.py cmake-build-release-libstdcxx-none systest nes-unit-tests \
    nes-single-node-worker nes-cli nes-repl nes-repl-embedded conntest-harness conntest-config-test
```

The script writes, for every library that the given targets need, a `cc_library` with its sources, a header library per
include directory, and its dependencies, between the `GENERATED` markers of the component's `BUILD.bazel`. Targets
outside the markers stay. A registry (`create_runtime_registry`, `add_registry_entry`) becomes `nes_registry` and
`nes_registry_entry` (`bazel/registry.bzl`), which generate the same C++ as the CMake functions. CMake links a plugin into
its component, which Bazel cannot without a cycle: a binary depends on the plugins and the registries' glue libraries.
The unit tests (`nes-unit-tests`) become one `cc_test` per CMake test target (`add_nes_test`), so that Bazel runs and
caches each on its own; libraries that link `nes-test-util` are `testonly`. Paths of the CMake build in a test's defines
(test data) become paths relative to the workspace, and their directories the test's data. The tests of nes-common are
hand-written. [`nautilus_build.py`](https://gist.github.com/ls-1801/dcd0ecf8e3944e9f3698b5650589fc1e) writes `third_party/nautilus.BUILD` the same way from a CMake configuration of nautilus.

OpenVINO's BUILD file comes from its CMake configurations for x86_64 and aarch64, in the same way:

[`openvino_configure.sh` and `openvino_build.py`](https://gist.github.com/ls-1801/5139863bc875749d67d63ba5593a7c22), from the root of the checkout:

```bash
openvino_configure.sh /tmp/ov-work    # configures the sources of @openvino, builds nothing
python3 openvino_build.py /tmp/ov-work/openvino /tmp/ov-work/build-x86_64 /tmp/ov-work/build-aarch64
```

`openvino_build.py` writes `third_party/openvino/BUILD.openvino.bazel`: a `cc_library` per compile group of each CMake
target (sources with the same flags, e.g. the CPU plugin's kernels for AVX2 and AVX-512), with the include directories
in CMake's order as `-I` flags. It also writes the files that the CMake build generates (the plugin registry, the CPU
plugin's dispatchers, oneDNN's configuration) to `third_party/openvino/generated/<architecture>/`. Rerun both after a
change of OpenVINO's version, patches or options.

## Dependencies

- **C++:** from the [Bazel Central Registry](https://registry.bazel.build), at the version of `vcpkg/vcpkg.json` where
  the registry has it. Add a `bazel_dep` to `MODULE.bazel`. A library that the registry does not have gets an
  `http_archive` in `MODULE.bazel` and a build file in `third_party/`.
- **A library cut down by a patch:** folly is the example. `MODULE.bazel` fetches the commit of the vcpkg port and
  applies its patch (`vcpkg/vcpkg-registry/ports/folly/0001-Folly-Patch.patch`). `third_party/folly.BUILD` compiles
  the sources that the patched CMake build compiles, and exports only the headers that the port installs.
- **Rust:** the crates of `Cargo.toml` and `Cargo.lock`. A cxx bridge is a `cxx_bridge` target
  (`bazel/cxx_bridge.bzl`).
- **Rust crates of the Cargo workspace:** a hand-written `BUILD.bazel` per crate (`rust_library`, `rust_test`, a
  `cargo_build_script` for a `build.rs`), with `all_crate_deps()` and `aliases()` from `@crates`; add the crate's
  `Cargo.toml` to `crate.from_cargo` in `MODULE.bazel`. Two workspace crates must not use one dependency name for
  different crates (crate_universe rejects it): the coordinator crates therefore depend on `madsim-tokio` under that
  name and call it `tokio` in their crate roots (`extern crate madsim_tokio as tokio`). Build scripts that run protoc
  use `bazel/protoc.bzl`.

## Differences to the CMake build

- The dependencies are release builds in every config (optimized, with `NDEBUG`, only line tables as debug
  information), as the CMake build links its prebuilt LLVM and, with `RELEASE_ONLY_DEPENDENCIES`, vcpkg's ports.
  NebulaStream's own code follows the config. `--config=deps-debug` builds the dependencies unoptimized, with debug
  information and assertions.
- Debug information is split DWARF (fission) in the debug build, the sanitizer configs and `relwithdebinfo`: the binary
  has symbols and line tables, types, variables and inlined frames are in `<binary>.dwp`, which only a request builds;
  gdb, lldb and UDB find it next to the binary. The stack traces of the log (cpptrace) have function names and
  addresses in the binary, but no lines in these builds; `//bazel:symbolize` adds files and lines:

  ```bash
  bazel build --config=remote //nes-single-node-worker:nes-single-node-worker.dwp
  bazel run //bazel:symbolize -- worker.log                         # --binary <binary> for a log of a remote test
  ```
- grpc (1.85.4) and protobuf (36.2) are newer than in vcpkg. Their older versions need C++ rules that Bazel 9 removed.
- Bazel links with mold, from its release archive, as part of the toolchain. The `ld.lld` of the official LLVM release
  needs `libxml2.so.2`, which Ubuntu 26.04 does not have. mold itself needs `libatomic.so.1` and `libgcc_s.so.1`: it
  starts with the loader and libraries of pinned Ubuntu 26.04 packages (`@mold_runtime`), on every host and worker.
- The toolchain compiles and links against a sysroot (`bazel/sysroot.bzl`) with glibc 2.28 and the Linux 4.18 headers
  (conda-forge's packages), not against the host's `/usr/include` and `/usr/lib`. The sysroot has no GCC: the
  compiler runtime is compiler-rt, from LLVM's releases for x86_64 and aarch64.
- The C++ standard library is libc++ (as the CMake presets `*-libcxx-*`), built from the LLVM sources with libc++abi.
  The unwinder is LLVM's libunwind from LLVM's releases, part of the toolchain's archive ([`llvm_archive.sh`](https://gist.github.com/ls-1801/a75ce5815e860e3af1b5d4d371caadf9),
  which also says how to make a new one): Rust's prebuilt standard library links it as `-lgcc_s`. The archives
  exist for x86_64 and aarch64 hosts (clang, the LLVM tools); both have the runtimes of both targets. LLVM registers the frames of JIT-compiled code for this unwinder
  (`third_party/llvm/0003-*.patch`).
- LLVM and MLIR (22.1.8, the version of NebulaStream's prebuilt archive) are built from source with LLVM's own Bazel
  build; `third_party/llvm` lists the libraries that the CMake build links. Two small patches let LLVM 22 compile as
  C++23 with libstdc++ 15 (`third_party/llvm/*.patch`; one is a backport from LLVM main).
- OpenSSL is the only TLS library, as in vcpkg: grpc and paho ask for BoringSSL, whose module is OpenSSL here
  (`third_party/boringssl_as_openssl`).
- cpptrace unwinds with the toolchain's unwinder, as vcpkg's. The registry's cpptrace brings nongnu libunwind, whose
  `_Unwind_*` functions replace the toolchain's; exceptions then cannot unwind through the code that nautilus compiles.
- OpenVINO (vcpkg's version and configuration: CPU plugin, IR frontend, static) is built from source with BUILD files
  that [`openvino_build.py`](https://gist.github.com/ls-1801/5139863bc875749d67d63ba5593a7c22) generates from its CMake configuration (see "BUILD files from the CMake build").
- The nautilus inlining pass (`cmake/NautilusInlining.cmake`, `bazel/nautilus_inlining.bzl`) is an LLVM pass plugin
  that the toolchain's clang loads for the targets of `nautilus_inline()`. It is built for the machine that compiles,
  against the LLVM headers of clang's release (in the tools archive) and libstdc++'s headers (clang's standard library),
  and it does not link LLVM: clang provides it. Only `ExtractGVPass`, which the release's clang does not contain, is
  compiled into the plugin. `--//bazel:nautilus_inlining=auto|on|off` is `NES_ENABLE_NAUTILUS_INLINING`: `auto` applies
  the pass without a sanitizer, `on` fails with one.
- Each unit test is a test of its own. CMake combines them into `nes-unit-tests`.

## Next steps

1. The coordinator's deterministic simulation: crate_universe drops the dependencies that madsim's crates declare for
   `cfg(madsim)`, so it does not build with Bazel yet.
