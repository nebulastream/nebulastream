# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Bats tests, as add_e2e_test of the CMake build (cmake/macros.cmake): bats runs the file with the binaries and the
shared library in the environment (NES_WORKER, NES_CLI, ..., NES_BATS_LIB, NES_DIR, NES_TEST_TMP_DIR).

Tests with docker = True start Docker Compose stacks: the Buildbarn workers have neither Docker nor network, so they
are manual and local (no sandbox, on the machine that runs Bazel): bazel test --test_tag_filters=docker //..."""

load("@rules_shell//shell:sh_test.bzl", "sh_test")

# The binaries of every bats test (add_e2e_test passes them all).
BINARIES = {
    "NES_CLI": "//nes-frontend/nebucli:nes-cli",
    "NES_REPL": "//nes-frontend/repl:nes-repl",
    "NES_REPL_EMBEDDED": "//nes-frontend/repl:nes-repl-embedded",
    "NES_SYSTEST": "//nes-systests/systest",
    "NES_WORKER": "//nes-single-node-worker",
}

BATS_LIB = "//:scripts/testing/distributed_bats_lib.bash"

def nes_bats_test(name, bats_file, docker = False, jobs = None, flags = ["--verbose-run", "--timing"], env = {}, data = [], tags = [], **kwargs):
    """A bats test of bats_file (in the package), with the binaries and the library of add_e2e_test.

    Args:
        name: the test's name (add_e2e_test's NAME)
        bats_file: the bats file
        docker: whether the test starts Docker Compose stacks (DOCKER_COMPOSE)
        jobs: bats parallelism (JOBS)
        flags: the flags of bats
        env: more environment variables (EXTRA_ENV); values may use $(rootpath ...)
        data: more test data (the bats file's directory is always included: the suites' setup copies it)
        tags: more tags
        **kwargs: further attributes of the sh_test
    """

    test_env = {variable: "$(rootpath %s)" % label for variable, label in BINARIES.items()}
    test_env.update({
        "NES_BATS_LIB": "$(rootpath %s)" % BATS_LIB,
        "NES_BATS": "$(rootpath @bats//:bin/bats)",
        "NES_JQ": "$(rootpath @jq//file)",
    })
    test_env.update(env)

    # The directory of the bats file, with the suite's test files (nes_offline_setup copies it, as add_e2e_test runs in
    # the source tree), and the given data; each file once.
    directory = bats_file.rpartition("/")[0]
    files = [bats_file] + (native.glob([directory + "/**"], exclude = [bats_file], allow_empty = True) if directory else [])

    # For bats-lib-test, which checks the suites of all bats files and their compose scripts.
    native.exports_files(files, visibility = ["//visibility:public"])
    files += [d for d in data if d not in files]
    sh_test(
        name = name,
        size = "medium",
        timeout = "long",
        srcs = ["//bazel:run_bats.sh"],
        args = ["$(rootpath %s)" % bats_file] + flags + (["--jobs", str(jobs)] if jobs else []),
        env = test_env,
        # The Docker tests use the host's Docker and its runtime image (NES_RUNTIME_BASE_IMAGE, as the CMake build).
        env_inherit = ["DOCKER_HOST", "HOME", "NES_RUNTIME_BASE_IMAGE"] if docker else [],
        data = files + [
            BATS_LIB,
            "@bats",
            "@bats//:bin/bats",
            "@jq//file",
            "//bazel/python:ovc",
        ] + BINARIES.values(),
        tags = tags + (["docker", "manual", "local", "requires-network"] if docker else []),
        **kwargs
    )
