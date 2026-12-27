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

Tests with docker = True start Docker Compose stacks (tag docker), one target per suite (bazel/in_vm.sh):

- with --config=remote, on Buildbarn's Firecracker workers: each test in a fresh VM with its own Docker daemon and
  without network. The VM has the runtime image as nes-runtime-base:vm (the digest of oci.pull nes_runtime_base in
  MODULE.bazel: when that changes, the VM images must be rebuilt), busybox and alpine; vm_env sets its size
  (VM_CPUS, VM_MEMORY_MIB).
- otherwise with the Docker daemon of the machine (DOCKER_HOST, if set), without a sandbox: the runtime image and the
  services' images are loaded from Bazel's tarballs, as in the VMs."""

load("//bazel:tests.bzl", "sh_test")


# The local Docker daemon of the Docker suites (DOCKER_HOST of the machine that runs Bazel), without the VMs.
DOCKER_HOST_LOCALLY = select({
    Label("//bazel:firecracker_enabled"): [],
    "//conditions:default": ["DOCKER_HOST"],
})

# The binaries of every bats test (add_e2e_test passes them all).
BINARIES = {
    "NES_CLI": "//nes-frontend/nebucli:nes-cli",
    "NES_REPL": "//nes-frontend/repl:nes-repl",
    "NES_REPL_EMBEDDED": "//nes-frontend/repl:nes-repl-embedded",
    "NES_SYSTEST": "//nes-systests/systest",
    "NES_WORKER": "//nes-single-node-worker",
}

BATS_LIB = "//:scripts/testing/distributed_bats_lib.bash"
LINKED_BATS_LIB = "//bazel:bats_lib_linked.bash"

# The pool of Buildbarn's Firecracker workers. The "test." prefix applies the properties to the test action only: the
# test's build actions stay on the normal workers.
# The runtime image, loaded by the Docker suites outside the VMs.
RUNTIME_IMAGE = "//docker:nes-runtime-base_tarball"

FIRECRACKER = {
    "test.OSFamily": "linux",
    "test.container-image": "docker://nes-bb-runner-firecracker:1",
    "test.firecracker": "true",
}

def nes_bats_test(name, bats_file, docker = False, jobs = None, flags = ["--verbose-run", "--timing"], env = {}, data = [], tags = [], binaries = None, ovc = True, vm_env = {}, vm_images = [], vm_timeout = None, shard_count = None, link_binaries = False, **kwargs):
    """A bats test of bats_file (in the package), with the binaries and the library of add_e2e_test.

    Args:
        name: the test's name (add_e2e_test's NAME)
        bats_file: the bats file, or a generated one (a label ":<rule>", whose test files come with data)
        docker: whether the test starts Docker Compose stacks (DOCKER_COMPOSE)
        jobs: bats parallelism (JOBS)
        flags: the flags of bats
        env: more environment variables (EXTRA_ENV); values may use $(rootpath ...)
        data: more test data (the bats file's directory is always included: the suites' setup copies it)
        tags: more tags
        binaries: the variables of BINARIES that the suite uses (default: all); the VM copies every file of the test
        ovc: whether the test needs the OpenVINO converter (//bazel/python:ovc, with its Python runtime)
        vm_env: more environment variables of the test, for the VM's size (VM_CPUS, VM_MEMORY_MIB)
        vm_images: image tarballs (oci_load's tarball) that the test loads first (the VM cannot pull; locally the same)
        vm_timeout: the timeout of a Docker suite (default: the test's)
        link_binaries: images without the binaries (bazel/bats_lib_linked.bash: the library's image builds write the
            binaries into the images in every run); for suites whose containers mount the test's directory and work
            in it, and which build their images and start Compose with the library
        shard_count: shards (run_bats.sh): each runs every shard_count-th @test of the file, in a VM each in its own VM.
            Each shard repeats setup_file.
        **kwargs: further attributes of the sh_test
    """

    binaries = {variable: label for variable, label in BINARIES.items() if binaries == None or variable in binaries}
    test_env = {variable: "$(rootpath %s)" % label for variable, label in binaries.items()}
    test_env.update({
        "NES_BATS_LIB": "$(rootpath %s)" % (LINKED_BATS_LIB if link_binaries else BATS_LIB),
        "NES_BATS": "$(rootpath @bats//:bin/bats)",
        "NES_JQ": "$(rootpath //bazel:jq)",
        "NES_YQ": "$(rootpath //bazel:yq)",
    })
    if link_binaries:
        test_env["NES_BATS_REAL_LIB"] = "$(rootpath %s)" % BATS_LIB
    test_env.update(env)

    # The directory of the bats file, with the suite's test files (nes_offline_setup copies it, as add_e2e_test runs in
    # the source tree), and the given data; each file once.
    if bats_file.startswith(":"):
        files = [bats_file]
    else:
        directory = bats_file.rpartition("/")[0]
        files = [bats_file] + (native.glob([directory + "/**"], exclude = [bats_file], allow_empty = True) if directory else [])

        # For bats-lib-test, which checks the suites of all bats files and their compose scripts.
        native.exports_files(files, visibility = ["//visibility:public"])
    files += [d for d in data if d not in files]
    data = files + [
        BATS_LIB,
        LINKED_BATS_LIB,
        "@bats",
        "@bats//:bin/bats",
        "//bazel:jq",
        "//bazel:yq",
    ] + (["//bazel/python:ovc"] if ovc else []) + binaries.values()
    args = ["$(rootpath %s)" % bats_file] + flags + (["--jobs", str(jobs)] if jobs else [])
    timeout = kwargs.pop("timeout", "long")
    if not docker:
        sh_test(
            name = name,
            size = "medium",
            timeout = timeout,
            srcs = ["//bazel:run_bats.sh"],
            args = args,
            env = test_env,
            data = data,
            tags = tags,
            shard_count = shard_count,
            **kwargs
        )
        return

    # A Docker suite: in a Firecracker VM under --config=remote, else with the local Docker daemon (bazel/in_vm.sh).
    # Images come from Bazel in both cases (the VMs cannot pull; locally no pull and no NES_RUNTIME_BASE_IMAGE); the
    # VMs have the runtime image preinstalled.
    vm_env_all = dict(test_env, NES_RUNTIME_BASE_IMAGE = "nes-runtime-base:vm")
    vm_env_all.update(vm_env)
    local_env = dict(vm_env_all)
    if vm_images:
        vm_env_all["NES_DOCKER_IMAGES"] = " ".join(["$(rootpath %s)" % image for image in vm_images])
    local_env["NES_DOCKER_IMAGES"] = " ".join(["$(rootpath %s)" % image for image in [RUNTIME_IMAGE] + vm_images])
    sh_test(
        name = name,
        size = "medium",
        timeout = vm_timeout or timeout,
        srcs = ["//bazel:in_vm.sh"],
        args = ["$(rootpath //bazel:run_bats.sh)"] + args,
        env = select({
            Label("//bazel:firecracker_enabled"): vm_env_all,
            "//conditions:default": local_env,
        }),
        # The local Docker daemon: no sandbox, so that the test reaches its socket. Only locally: the VMs have their own
        # daemon, and the machine's DOCKER_HOST would change the remote actions' cache keys.
        env_inherit = DOCKER_HOST_LOCALLY,
        data = data + ["//bazel:run_bats.sh"] + vm_images + select({
            Label("//bazel:firecracker_enabled"): [],
            "//conditions:default": [RUNTIME_IMAGE],
        }),
        exec_properties = FIRECRACKER,
        tags = tags + ["docker", "no-sandbox"],
        shard_count = shard_count,
        **kwargs
    )
