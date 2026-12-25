# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The helpers of bazel/rust/BUILD.bazel: rules_rust's repositories, the C++ toolchain's files per host, and a
rust_toolchain as rules_rust generates it."""

load("@rules_rust//rust:toolchain.bzl", "rust_toolchain")

# The parts of the toolchains, not of //...: a host without an execution platform of the other architecture (an
# aarch64 machine without --config=remote) cannot analyze those of that architecture. A toolchain that Bazel selects
# builds them.
MANUAL = ["manual"]

ARCHITECTURES = [
    "aarch64",
    "x86_64",
]

def tools(host, target):
    """rules_rust's repository with the rustc of the host and the prebuilt std of the target."""
    return "@rust_linux_%s__%s-unknown-linux-gnu__nightly_tools//" % (host, target)

def constraints(arch):
    return [
        "@platforms//cpu:" + arch,
        "@platforms//os:linux",
    ]

def nes_rust_toolchain(name, host, target, rust_std, rustc_lib, extra_rustc_flags = [], tags = []):
    """As the generated rust_toolchain of rules_rust's nightly (its repository's BUILD.bazel)."""
    repository = tools(host, target)
    rust_toolchain(
        name = name,
        binary_ext = "",
        cargo = repository + ":cargo",
        cargo_clippy = repository + ":cargo_clippy_bin",
        channel = "nightly",
        clippy_driver = repository + ":clippy_driver_bin",
        default_edition = "2024",
        dylib_ext = ".so",
        exec_triple = host + "-unknown-linux-gnu",
        extra_rustc_flags = extra_rustc_flags,
        iso_date = "2026-10-21",
        linker = repository + ":rust-lld",
        linker_type = "direct",
        llvm_cov = repository + ":llvm_cov_bin",
        llvm_lib = repository + ":llvm_lib",
        llvm_profdata = repository + ":llvm_profdata_bin",
        rust_doc = repository + ":rustdoc",
        rust_objcopy = repository + ":rust-objcopy",
        rust_std = rust_std,
        tags = tags,
        rustc = repository + ":rustc",
        rustc_lib = rustc_lib,
        rustfmt = repository + ":rustfmt_bin",
        staticlib_ext = ".a",
        stdlib_linkflags = [
            "-ldl",
            "-lpthread",
        ],
        target_triple = target + "-unknown-linux-gnu",
        version = "1.101.0",
    )

# mold and libunwind of the C++ toolchain of each host (MODULE.bazel), for the build scripts of the std from source.
MOLD = {
    "aarch64": "@mold_aarch64//:bin/mold",
    "x86_64": "@mold//:bin/mold",
}

UNWIND = {
    "aarch64": "@llvm_distribution_aarch64//:lib/aarch64-unknown-linux-gnu/libunwind.a",
    "x86_64": "@llvm_distribution//:lib/x86_64-unknown-linux-gnu/libunwind.a",
}

# rustc's libraries without the prebuilt std's metadata (bazel/rust_tools.bzl).
RUSTC_LIBRARIES = {
    "aarch64": "@rustc_libraries_aarch64//:rustc_lib",
    "x86_64": "@rustc_libraries//:rustc_lib",
}

