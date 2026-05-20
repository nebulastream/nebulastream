---
name: nes-build
description: Configure, build and test NebulaStream via the untracked CMakeUserPresets.json in the devcontainer. Use whenever building, compiling, reconfiguring or running tests (ctest) with CMake in a NebulaStream checkout or worktree — never invoke cmake/ninja with ad-hoc flags.
---

# Building NebulaStream with CMake presets

All CMake builds go through the presets in `CMakeUserPresets.json`. The file is
installed automatically into the checkout root on container creation/start and
excluded from git via `.git/info/exclude` (never commit `CMakeUserPresets.json`
or a root `CMakePresets.json`).

## 1. Ensure the presets are in place

For the main workspace checkout this runs automatically. For a new git worktree
(e.g. under `/worktrees/<name>`), run:

```bash
/usr/local/bin/nes-setup-cmake-presets.sh /worktrees/<name>
```

(or `bash .devcontainer/setup-cmake-presets.sh` when `.devcontainer/` is present).
An existing, differing `CMakeUserPresets.json` is kept unless `--force` is passed.

## 2. Pick a preset

List the visible presets:

```bash
cmake --list-presets
cmake --build --list-presets
```

Default to `debug-none-local` (or `nes-debug-libstdcxx-none`) on `amd64` unless
the user asks for something else. Other presets include `relwithdebinfo-none-local`
(`nes-relwithdebinfo-libstdcxx-none`), `release-none-local`
(`nes-release-libstdcxx-none`), and sanitizer variants (`debug-address-libcxx`,
`debug-thread-libcxx`, `debug-undefined-libcxx`).

## 3. Configure and build

```bash
# configure (only needed the first time or after CMakeLists / preset changes)
cmake --preset debug-none-local

# build specific targets (preferred — avoids linking ~90 debug binaries at once)
cmake --build --preset debug-none-local --target <target> [<target>...] -j 8
```

Rules:
- Always use `--preset`; never `cmake -B ... -D...` or bare `ninja` with hand-written flags.
- Prefer building only the targets relevant to the change (e.g. `--target systest` or specific unit test targets) rather than `--target all` in Debug mode.

## 4. Tests

```bash
ctest --test-dir cmake-build-debug-none-local -LE DockerCompose -R <regex> --output-on-failure
```

`-LE DockerCompose` skips tests that require a Docker daemon.
