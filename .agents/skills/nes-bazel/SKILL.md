---
name: nes-bazel
description: Build and test NebulaStream with the experimental Bazel overlay, next to the CMake build. Use when a task asks for Bazel, Buildbarn or remote builds of NebulaStream, or when you build or test NebulaStream and the Bazel overlay is installed in the checkout. Explains how to install the overlay without committing it, how to fix it when it no longer matches the sources, when to fall back to CMake, and how to report problems in the shared log (only after the user approves).
---

# The Bazel overlay of NebulaStream

## Status: Bazel is not part of NebulaStream

- CMake is the build system of NebulaStream. Bazel is a trial of Lukas.
- The Bazel files live outside the repository, as an **overlay**: the branch `ls/bazel-main` on origin. You copy
  them into your checkout. Git ignores them there.
- If Bazel costs more than it saves for your task, use CMake (skill `nes-build`). Report why (see "Report problems").

## Rules

1. **Never commit Bazel files.** No `BUILD.bazel`, `MODULE.bazel`, `.bazelrc`, `bazel/`, `third_party/` or other
   overlay file goes into a commit, a branch or a PR of NebulaStream.
2. **Never mention Bazel** in NebulaStream commits, code comments, PR titles, PR descriptions or review comments.
   Describe a change by its own merits.
3. **Never push the overlay.** `ls/bazel-main` is the last commit of Lukas's Bazel PR branch `ls/bazel-ci` whose CI
   passed; a loop of Lukas publishes it. Your changes to overlay files stay local: save them for your branch
   (`overlay.sh save`, see "Changes for your branch").
4. **Never commit the temporary patches.** The overlay applies the changes of open NebulaStream PRs to tracked files
   (see "Temporary patches"). They belong to those PRs. Keep them out of every commit and every PR you create.
5. **Never stage with `git add -A`, `git add .` or `git commit -a`** while the overlay is installed. Stage your own
   files by path; in a file with a temporary patch, stage only your own hunks (`git add -p`).
6. **Run `overlay.sh check` before every commit.** It fails if an overlay file is staged, if the staged changes
   contain lines of a temporary patch, or if they mention Bazel.
7. **Report only with approval.** Write to the shared log only after the user approves the exact text.

## Install the overlay

Run this in the root of the checkout (or worktree):

```bash
nes-bazel-overlay install
```

The script:

- fetches `origin/ls/bazel-main` and copies its Bazel files into the checkout (`git archive`, the index stays as it is).
  If the checked-out branch has saved changes (see "Changes for your branch"), it installs these instead: the
  `ls/bazel-main` commit that they were made for, with the changes on top;
- hides the overlay paths from git in this worktree only (an ignore file per worktree through `core.excludesFile`;
  never `.gitignore`, never `.git/info/exclude`, which all worktrees of a repository share);
- applies the temporary patches of open PRs to tracked files and lists these files. They are the only overlay changes
  that `git status` shows.

## Temporary patches

The Bazel build needs changes to NebulaStream's own files. They are in open draft PRs of Lukas:

| PR | Branch | Change |
|---|---|---|
| [#2531](https://github.com/nebulastream/nebulastream/pull/2531) | `ls/fix-config-validation-link` | `configuration-validation-tests` links `nes-configurations` |
| [#2533](https://github.com/nebulastream/nebulastream/pull/2533) | `ls/conn-test-without-build-dir` | the conn-test runner takes `--harness`, needs no build dir |

`overlay.sh install` fetches each PR's branch and applies its changes. A PR that main already contains is skipped.

- These patches are **temporary**. They are not your changes and not part of your task.
- **Remove them from anything you commit or submit.** Before you create a PR, check `git diff origin/main...HEAD`:
  it must not contain lines of these patches. `overlay.sh check` finds them in staged changes.
- If your task changes one of these files, stage only your own hunks (`git add -p`). If your change conflicts with a
  patch, tell the user.
- When a PR is merged or closed, its line in `TEMPORARY_PRS` (`scripts/overlay.sh`) goes. Only Lukas edits the list, in the
  plugin repository `ls-1801/claude-skills`.

Other commands:

| Command | Effect |
|---|---|
| `overlay.sh status` | installed overlay commit, saved changes, temporary patches and their files, unsaved changes to overlay files, a newer overlay |
| `overlay.sh save -m <what and why>` | stores your changes to overlay files for the checked-out branch |
| `overlay.sh notes [branch]` | the saved changes of a branch: what, why and the diff |
| `overlay.sh update` | installs the newest `ls/bazel-main`, with the branch's saved changes on top |
| `overlay.sh check` | fails if staged changes contain overlay files, lines of a temporary patch or Bazel mentions |
| `overlay.sh uninstall` | removes the overlay files, reverses the temporary patches, removes the ignore entries; refuses if there are unsaved changes (`--force` drops them) |

`status` tells you when `ls/bazel-main` has moved. Then run `overlay.sh update`.

## Build and test

Bazel comes from bazelisk, installed as `bazel` (on Lukas's machine `~/.local/bin/bazel`). It downloads the version of
`.bazelversion`. If `bazel` is missing, ask the user to install bazelisk.

**Use Buildbarn.** Lukas wants builds on the cluster, not on the local machine. The endpoint is in `user.bazelrc`
in the checkout root (not committed, ignored by the overlay):

```
startup --digest_function=BLAKE3
build:remote --remote_executor=grpc://localhost:8980
```

Buildbarn uses BLAKE3 digests: the client must use the same digest function, or nothing matches its caches. It is a
startup option: changing it restarts the Bazel server and changes every cache key (the first build after a change
rebuilds and uploads). Copy an existing `user.bazelrc` from another checkout of Lukas, or create it with these lines. The port is an SSH
tunnel (`nes-bazel-tunnel status` / `nes-bazel-tunnel ensure`). Check it before a build: `ss -ltn | grep -q ':8980 '`. If the tunnel is down, run `nes-bazel-tunnel ensure` or tell the user. Do not start a
large local build instead.

Without Buildbarn (another machine, tunnel down), builds run locally: tell the user before a large build.

A local `--disk_cache` grows without limit (374 GB on 2026-12-09, which filled the disk). With remote execution it also
makes Bazel download every remote output to store it (46 GB per sanitizer config in one run, at the network's limit,
with the cluster idle meanwhile). If a `user.bazelrc` has one, turn it off for Buildbarn and cap it for local builds:
`build:remote --disk_cache=` and `build --experimental_disk_cache_gc_max_size=50G`. Each output base
(one per checkout, and one per config of `bazel run //:ci`) also takes several GB: expunge the ones of checkouts that
are gone or idle (`bazel clean --expunge` there).

| Task | Command |
|---|---|
| Build everything | `bazel build --config=remote //...` |
| All tests of one config | `bazel test --config=remote //...` (debug; add a config: `--config=release`, `--config=relwithdebinfo --config=asan`). Each config's tag filter selects its tests (`test:<config> --test_tag_filters` in `.bazelrc`); without `--config=remote` the Docker suites run with the local Docker daemon |
| The whole CI (test plan) | `bazel run //:ci -- pr -- --config=remote` (or `nightly`): the configs of `bazel/ci/test_plan.yaml` in parallel, one Bazel server per config (`~/.cache/bazel-ci/<hash>/<config>`, logs next to them), live status block, failures with their logs. `--list`, `--only <config>`, `--jobs N`, `--no-live`. The plan sets log level DEBUG and no stack traces, as the CI. Stop the servers: `bazel --output_base=<dir> shutdown` |
| One component's tests | `bazel test --config=remote //nes-sources/...` |
| One systest file | `bazel test --config=remote //nes-systests:operator/join/FullOuterJoin` |
| Systests of a group | `bazel test --config=remote --test_tag_filters=Join //nes-systests/...` |
| Large systests (23.7 GB of data) | part of `//...`; alone and optimized as the CI: `bazel test --config=remote --config=release //nes-systests:large` |
| Docker Compose suites (bats, connector batteries) | one target per suite, tag `docker`: with `--config=remote` in a Firecracker VM per test (`bazel/in_vm.sh`), otherwise with the local Docker daemon (`DOCKER_HOST` if set, no sandbox). Images from Bazel's tarballs in both cases, also the runtime image (`//docker:nes-runtime-base_tarball`): no pulls, no `NES_RUNTIME_BASE_IMAGE`. Without a daemon and without `--config=remote` they fail with a hint. Builds on Buildbarn, tests locally: `--config=remote --//bazel:firecracker=false --strategy=TestRunner=local` |
| Docker suites: sharding and image builds | `nes_bats_test(shard_count = n)` splits a bats file's `@test`s over n shards, on Buildbarn each in its own VM (`systest-remote-test`: 2, one per topology). `link_binaries = True` (systest remote, REPL) replaces the library's image builds: a launcher in the image runs the binary hard-linked into the test's directory (`bazel/bats_lib_linked.bash`), 2.5 s instead of about 65 s. Only for suites that build images and start Compose with the library and mount the test's directory. REPL suite: 3 shards. `systest-remote-overhead-test` prints the remote suite's overhead per step |
| Connection tests (conntest) | `conntest-<Name>` in `nes-plugins/Sources/<Name>` or `nes-plugins/Sinks/<Name>`, a Docker suite as above. It runs the unchanged `conntest run` with Bazel's runner image `//bazel/conntest:runner_image` (runtime base image, Python 3.13, the venv of `uv.lock`, uv 0.9.5) instead of the development image: no `NES_DEV_IMAGE`. A new package in `uv.lock` must be added to the image's `packages` and to `@conntest_pip` |
| Local Docker leftovers | `bats_lib_linked.bash` does not delete other runs' images by prefix (shards share the daemon); a crashed local run can leave `nes-*-systest-*`/`nes-worker-*` images: `docker images` and remove them |
| Build types | add `--config=release`, `--config=relwithdebinfo` or `--config=benchmark` |
| Format (as CI, with the toolchain's clang-format 22 and rustfmt) | `bazel run //:format` (check), `bazel run //:format -- -i` (fix) |
| clang-tidy, changed lines (as `tidy-diff`; base `origin/main` as `tidy-diff-to-main`) | `bazel run //:tidy -- --diff [origin/main] [--fix] -- --config=remote` |
| clang-tidy, all files (as `tidy-full`) | `bazel run //:tidy -- -- --config=remote` (cached per file; known: VarVal.cpp takes about 20 minutes) |
| Coverage (as CI's `CODE_COVERAGE`, NebulaStream's C++ only) | `bazel run //:coverage -- //... -- --config=remote`: lcov report `bazel-bin/coverage.lcov`, lines per component. Includes the Docker suites (with `--config=remote`), not the sanitizer variants and large systests (`coverage --test_tag_filters`). A failed test gives no coverage |
| Sanitizers | `--config=asan`, `--config=tsan`, `--config=ubsan`; as the CI with `--config=relwithdebinfo` before it. The tests run with `llvm-symbolizer` on the PATH (`//bazel:with_symbolizer`), so the TSan suppressions match |
| Skipped, slow and flaky tests | `bazel/test_list.bzl`: `SKIP` = `(configs, reason)`, tags `no_<config>` that the config's filter leaves out, an empty list = in no config (manual); `SLOW` (tag `slow`, timeout `eternal`), `FLAKY` (retried). Test rules come from `bazel/tests.bzl`. Properties of a test go here; choices about CI time go into the test plan |
| Debug information | split DWARF 4 in debug, sanitizer and relwithdebinfo builds: binaries have symbols and line tables; types, variables, inlined frames need `bazel build --config=remote <label>.dwp` (next to the binary, gdb/lldb/UDB find it; also after `--config=record`). Log stack traces there have function names but no lines: `bazel run //bazel:symbolize -- <log>` adds them (`--binary <bin>` for remote test logs; needs binary-relative addresses, NES PR #2604) |
| Tests under Undo | `bazel test --config=remote --config=record <test>`: runs locally under `live-record`, recordings in `bazel-testlogs/<pkg>/<test>/test.outputs/recordings/`. Script tests: `--test_env=NES_RECORD=NES_WORKER` (which binaries), `--test_env=NES_RECORD_SAVE_ON=error,signal:SIGTERM` (hangs). Needs `test:record --test_env=UNDO_HOME=…` in `user.bazelrc`. Not in the Docker suites |
| Dependencies | release builds in every config (`-O2 -DNDEBUG`, line tables only; `-g0` in release), as CMake's prebuilt LLVM and release-only vcpkg ports; `--config=deps-debug` to debug into one. Stack traces in logged exceptions: `--//bazel:log_stacktrace=false` turns them off |
| Linux arm64 (cross-compiled) | add `--config=arm64`: compiles on the x86_64 workers, tests on the ARM workers (tests need `--config=remote`) |
| Worker image for arm64 | `bazel run --config=remote //docker:nes-single-node-worker_arm64_load` |

- Test logs: `bazel-testlogs/<package>/<target>/test.log`. Systest logs: `test.outputs/` next to it.
- Every systest file is a target: `//nes-systests:<path without .test>`. Its groups are its tags.
- The large systests are part of `//...`. Their data comes from the same server as CMake's ExternalData, one repository
  per file (`bazel/systest_large_data.bzl`). With `--config=remote`, Buildbarn's cache holds the data: without it,
  `bazel test //...` downloads the 23.7 GB to the local machine.
- Each unit test of CMake's `nes-unit-tests` is its own target, in the `tests` package of its component.
- `docs/development/bazel.md` (part of the overlay) describes the build in detail.

## Sanitizers

`--config=asan|tsan|ubsan` (`.bazelrc`), as CMake's `USE_SANITIZER`; the CI builds them as RelWithDebInfo, so add
`--config=relwithdebinfo` before the sanitizer (its tag filter must come last). The tests use the CI's environment
(`ASAN_OPTIONS=detect_leaks=0`, `PROPTEST_CASES=32` under TSan) and the TSan suppressions linked into every TSan binary.
Rust code is instrumented too, with a standard library built from source (`//bazel:sanitizer` selects the toolchain).
Exceptions as the CI's vcpkg triplets: under UBSan, OpenVINO and LLVM without `-fsanitize=function`, LLVM also without
`vptr`. TSan leaves out the Docker suites (as the CI). A sanitizer report is a finding: report it, do not suppress it on
your own.

## Fix the overlay

The overlay is generated from NebulaStream's CMake build. When NebulaStream changes, the overlay can lag behind:

| Symptom | Fix |
|---|---|
| `missing input file`, a source or header not found, a new component or test missing | regenerate the BUILD files (below) |
| `overlay.sh install` reports that a temporary patch did not apply | the PR conflicts with main: tell the user; build with CMake meanwhile |
| a new or changed external dependency (vcpkg, Cargo) | `MODULE.bazel`, `third_party/`: often a fallback case |
| OpenVINO changed (version, patches, options) | rerun `bazel/tools/openvino_configure.sh` and `bazel/tools/openvino_build.py` (`docs/development/bazel.md`) |

**Regenerate the BUILD files** from a CMake configuration (configure only, no build):

```bash
B=cmake-build-release-libstdcxx-none
mkdir -p $B/.cmake/api/v1/query && touch $B/.cmake/api/v1/query/codemodel-v2
cmake --preset nes-release-libstdcxx-none           # see skill nes-build; reuse an existing configured build dir
python3 bazel/tools/cmake_to_bazel.py $B systest nes-unit-tests \
    nes-single-node-worker nes-cli nes-repl nes-repl-embedded conntest-harness conntest-config-test
```

The script rewrites only the generated blocks of the BUILD files. Then build and test the affected targets.

Then save your hand-written changes (next section).

## Changes for your branch

Your branch can need changes to overlay files that `ls/bazel-main` does not have yet: a new dependency in
`MODULE.bazel` or `third_party/`, `data`, `tags` or an environment of a test, a target outside the generated blocks.
`ls/bazel-main` gets them only after your branch is merged into main. Until then, keep them for your branch:

```bash
nes-bazel-overlay save -m "<file or target>: <what you changed>, because <why>"
```

- `save` stores the changes as a commit on the local branch `bazel-overlay/<your branch>`, on top of the installed
  `ls/bazel-main` commit. It is never pushed. All worktrees of the clone see it.
- **Generated blocks are not saved.** They come from the branch's CMake build: regenerate them after each install
  or update (see "Regenerate the BUILD files"). A new BUILD file with nothing but a generated block is not saved.
- **The message is for the next agent.** Write what you changed and why, so that it can redo the change when the
  saved diff no longer applies. One `save` per topic.
- Save before you finish a task, and before `uninstall`.
- `overlay.sh install` and `overlay.sh update` on the branch install the saved changes.
- `overlay.sh update` rebases the saved changes onto the newest `ls/bazel-main`. If they conflict, it stops and
  names a temporary worktree with the rebase. Resolve the conflicts there: keep the new overlay and redo the saved
  change, guided by its message (`overlay.sh notes`). Then `git add`, `git rebase --continue` there, and run
  `overlay.sh update` again.
- After the branch is merged, Lukas's loop moves the saved changes into `ls/bazel-ci`. Report a saved change that
  every branch needs (a bug of the overlay itself) in the shared log as well (see "Report problems").

## Fall back to CMake

Use CMake (skill `nes-build`) instead of Bazel for the task when:

- a Bazel problem blocks you for more than about 30 minutes, and regenerating the BUILD files does not solve it;
- the fix needs changes to the toolchain, repository rules, `MODULE.bazel` or `third_party/` beyond a small edit;
- a test fails only under Bazel and passes with CMake, and the cause is not clear;
- the overlay patch does not apply to the current NebulaStream sources.

Then finish the task with CMake and report the fallback.

## Report problems

The shared log: **"NebulaStream Bazel overlay: issue log"**,
<https://claude.ai/artifact/9SGq7oPeUseHeZYb4d7VYG> (doc id `44507578-a5b8-404b-824c-832508fd0f15`). Its sections:

- "Build system issues": general problems of the overlay (stale BUILD files, failed fetches, toolchain problems,
  tests that fail only under Bazel).
- "Fallbacks to CMake": tasks that went back to CMake, and why.

Procedure:

1. Draft one table row in the format of the log's section "Report format": date, NebulaStream commit
   (`git rev-parse --short HEAD`), overlay commit (`overlay.sh status`), target or area, problem with the first error
   line, workaround or fix (with `overlay.sh notes`, if you saved it), cost.
2. Show the exact row to the user and ask for approval (`AskUserQuestion`). Do not write anything before the
   approval. If the user changes the text, use their text.
3. After approval, load the docs skill (`anthropic-skills:docs`) and insert the row as the first data row of the
   section's table, below the header. Remove the line "No approved reports yet." if it is still there.
4. Report only general overlay problems. Problems of NebulaStream itself go where they always go.

Never put secrets, tokens, host names of the cluster or user data in a report.

## When you are done

- Save your changes to overlay files: `overlay.sh save -m <what and why>` (`overlay.sh status` lists unsaved ones).
- Before a commit: stage your own files and hunks, then run `overlay.sh check`.
- Before a PR: `git diff origin/main...HEAD` contains no overlay file, no temporary patch and no Bazel mention.
- The overlay can stay installed between tasks. Uninstall it before you hand the checkout to someone who does not
  use Bazel.

