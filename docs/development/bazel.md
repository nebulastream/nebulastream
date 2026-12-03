# Building with Bazel (work in progress)

NebulaStream moves from CMake and vcpkg to [Bazel](https://bazel.build). Bazel grows next to the CMake build, and
CMake stays the build of record until Bazel builds and tests everything.

## What Bazel builds today

Everything that the systests need, and their tests:

| Target | What it is |
|---|---|
| `//nes-systests/systest` | the systest runner with the embedded engine, all components and plugins |
| `//nes-common:all` (tests) | the unit tests of nes-common, one test per file |
| `//nes-calcite-planner:PlannerTest`, `:native_library_test` | the planner's tests, and a test of its native library |
| `//nes-physical-operators/rust/cast-to-unix-timestamp:nes_rust_timestamp_test` | a Rust crate's tests |

Run the systests from the repository root (the binary finds the test files and test data by relative paths):

```bash
bazel build --config=release //nes-systests/systest
bazel-bin/nes-systests/systest/systest -t nes-systests/calcite
```

Its logs and result files go to `bazel-systest/`.

## Use

Install [bazelisk](https://github.com/bazelbuild/bazelisk) as `bazel`. It downloads the Bazel version of
`.bazelversion`. Then:

```bash
bazel test //...                      # build everything, run all tests
bazel build //nes-common              # one target
bazel test //nes-common:all --config=asan
```

Bazel downloads every tool itself: clang (LLVM 22.1.2), the mold linker, a sysroot with glibc and libstdc++ (Ubuntu
26.04's packages), the Rust nightly, a JDK, GraalVM and all libraries. GraalVM's native-image compiles with the same
clang. The host needs bazelisk and a shell, nothing else: builds do not depend on the host's compilers, libraries or
headers, so different machines can share a cache (`--disk_cache`, `--remote_cache`).

The build types and sanitizers of the CMake presets are configs (see `.bazelrc`):

| CMake | Bazel |
|---|---|
| `CMAKE_BUILD_TYPE=Debug` | (default) |
| `RelWithDebInfo`, `Release`, `Benchmark` | `--config=relwithdebinfo`, `--config=release`, `--config=benchmark` |
| `NES_SANITIZER=address`, `undefined`, `thread` | `--config=asan`, `--config=ubsan`, `--config=tsan` |
| `NES_LOG_LEVEL=...` | `--//bazel:log_level=...` |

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
| `MODULE.bazel.lock`, `maven_install.json`, `Cargo.lock` | the resolved versions; commit them |
| `.bazelrc` | the compiler flags and warnings of `CMakeLists.txt`, the configs |
| `bazel/` | build settings, `BuildInfo.hpp`, registries, the cxx bridge generator, the native-image rule |
| `bazel/tools/` | the migration scripts: BUILD files from the CMake build |
| `third_party/` | build files of the libraries that the Bazel Central Registry does not have, or not as we need them |
| `bazel/sysroot.bzl` | the sysroot of the toolchain, from Debian packages |
| `<component>/BUILD.bazel` | the targets of a component |

## BUILD files from the CMake build

While both build systems exist, the BUILD files of the C++ components come from the CMake build:

```bash
mkdir -p cmake-build-release-libstdcxx-none/.cmake/api/v1/query && touch cmake-build-release-libstdcxx-none/.cmake/api/v1/query/codemodel-v2
cmake --preset nes-release-libstdcxx-none                       # writes the target graph
python3 bazel/tools/cmake_to_bazel.py cmake-build-release-libstdcxx-none systest
```

The script writes, for every library that the given targets need, a `cc_library` with its sources, a header library per
include directory, and its dependencies, between the `GENERATED` markers of the component's `BUILD.bazel`. Targets
outside the markers stay. A registry (`create_runtime_registry`, `add_registry_entry`) becomes `nes_registry` and
`nes_registry_entry` (`bazel/registry.bzl`), which generate the same C++ as the CMake functions. CMake links a plugin into
its component, which Bazel cannot without a cycle: a binary depends on the plugins and the registries' glue libraries.
`bazel/tools/nautilus_build.py` writes `third_party/nautilus.BUILD` the same way from a CMake configuration of nautilus.

## Dependencies

- **C++:** from the [Bazel Central Registry](https://registry.bazel.build), at the version of `vcpkg/vcpkg.json` where
  the registry has it. Add a `bazel_dep` to `MODULE.bazel`. A library that the registry does not have gets an
  `http_archive` in `MODULE.bazel` and a build file in `third_party/`.
- **A library cut down by a patch:** folly is the example. `MODULE.bazel` fetches the commit of the vcpkg port and
  applies its patch (`vcpkg/vcpkg-registry/ports/folly/0001-Folly-Patch.patch`). `third_party/folly.BUILD` compiles
  the sources that the patched CMake build compiles, and exports only the headers that the port installs.
- **Rust:** the crates of `Cargo.toml` and `Cargo.lock`. A cxx bridge is a `cxx_bridge` target
  (`bazel/cxx_bridge.bzl`).
- **Java:** the artifacts of `maven.install` in `MODULE.bazel`. After a change, run `bazel run @maven//:pin`.

## Differences to the CMake build

- grpc (1.85.4) and protobuf (36.2) are newer than in vcpkg. Their older versions need C++ rules that Bazel 9 removed.
  protobuf 36.2 is also the protobuf-java version of the planner.
- Bazel links with mold, from its release archive, as part of the toolchain. The `ld.lld` of the official LLVM release
  needs `libxml2.so.2`, which Ubuntu 26.04 does not have.
- The toolchain compiles and links against a sysroot (`bazel/sysroot.bzl`) of pinned Ubuntu 26.04 packages from
  snapshot.ubuntu.com, not against the host's `/usr/include` and `/usr/lib`.
- LLVM and MLIR (22.1.8, the version of NebulaStream's prebuilt archive) are built from source with LLVM's own Bazel
  build; `third_party/llvm` lists the libraries that the CMake build links. Two small patches let LLVM 22 compile as
  C++23 with libstdc++ 15 (`third_party/llvm/*.patch`; one is a backport from LLVM main).
- OpenSSL is the only TLS library, as in vcpkg: grpc and paho ask for BoringSSL, whose module is OpenSSL here
  (`third_party/boringssl_as_openssl`).
- cpptrace unwinds with libgcc, as vcpkg's. The registry's cpptrace uses libunwind, whose `_Unwind_*` functions replace
  libgcc's; exceptions then cannot unwind through the code that nautilus compiles.
- OpenVINO is the official shared build of vcpkg's version.
- The nautilus inlining pass (a compiler plugin, `cmake/NautilusInlining.cmake`) is not applied yet.
- Each test file is a test of its own. CMake combines the unit tests into `nes-unit-tests`.

## Next steps

1. The unit tests of the other components (`cmake_to_bazel.py ... nes-unit-tests`).
2. The nautilus inlining pass, and OpenVINO's plugins next to its library (the inference systests).
3. The single-node worker, the frontend and the other binaries.
4. CI.
