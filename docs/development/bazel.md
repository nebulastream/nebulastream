# Building with Bazel (work in progress)

NebulaStream moves from CMake and vcpkg to [Bazel](https://bazel.build). Bazel grows next to the CMake build, and
CMake stays the build of record until Bazel builds and tests everything.

## What Bazel builds today

| Target | What it is |
|---|---|
| `//nes-common`, `//nes-common:nes-schema`, `//nes-common:nes-test-util` | nes-common, with its Rust logging bindings |
| `//nes-common:all` (tests) | the 17 unit tests of nes-common, one test per file |
| `//grpc` | the protobuf messages and the worker's gRPC service (nes-grpc) |
| `//nes-calcite-planner:planner`, `:nes-calcite-planner_deploy.jar` | the Calcite planner and its self-contained jar |
| `//nes-calcite-planner:PlannerTest` | the planner's JUnit tests |
| `//nes-calcite-planner:native_library` | the planner as a native library (GraalVM native-image), for nes-calcite |
| `//nes-calcite-planner:native_library_test` | plans a query through the C interface of the native library |

## Use

Install [bazelisk](https://github.com/bazelbuild/bazelisk) as `bazel`. It downloads the Bazel version of
`.bazelversion`. Then:

```bash
bazel test //...                      # build everything, run all tests
bazel build //nes-common              # one target
bazel test //nes-common:all --config=asan
```

Bazel downloads every tool itself: clang (LLVM 22.1.2), the Rust nightly, a JDK, GraalVM and all libraries. The host
needs only `mold`, `gcc` (native-image links with it) and libstdc++. These are in the development images.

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
| `bazel/` | build settings, `BuildInfo.hpp`, the cxx bridge generator, the native-image rule |
| `third_party/` | build files of the libraries that the Bazel Central Registry does not have |
| `<component>/BUILD.bazel` | the targets of a component |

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
- Bazel links with mold. The `ld.lld` of the official LLVM release needs `libxml2.so.2`, which Ubuntu 26.04 does not have.
- Each test file is a test of its own. CMake combines the unit tests into `nes-unit-tests`.

## Next steps

1. The other C++ components, bottom up: nes-data-types, nes-memory, nes-configurations, and so on.
2. The code generation of the plugin registries (CMake: `add_custom_command`).
3. nautilus and LLVM/MLIR, OpenVINO, paho-mqtt and librdkafka.
4. The systests and CI.
