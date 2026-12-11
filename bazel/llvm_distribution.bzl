# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The build's LLVM as the C++ toolchain's root (llvm.toolchain_root in MODULE.bazel), from an archive of
bazel/tools/llvm_archive.sh: clang and the LLVM binutils for x86_64 hosts, and the runtimes (compiler-rt, libunwind) of
the x86_64 and aarch64 targets, from LLVM's releases. Nothing runs on the host: Macs and ARM hosts fetch the same
repository for --config=remote. The BUILD file is toolchains_llvm's own (BUILD.llvm_repo.tpl), as for its downloaded
distributions, with the runtimes' files added."""

_RUNTIMES = """
# The runtimes of the links (//bazel:linker_files): libunwind and its libgcc_s replacement per target
# (bazel/tools/llvm_archive.sh).
filegroup(
    name = "runtimes",
    srcs = glob(["lib/*-unknown-linux-gnu/*"]),
    visibility = ["//visibility:public"],
)

exports_files(glob(["lib/*-unknown-linux-gnu/*"]))
"""

def _llvm_distribution_impl(rctx):
    rctx.download_and_extract(url = rctx.attr.urls, sha256 = rctx.attr.sha256, stripPrefix = rctx.attr.strip_prefix)
    rctx.file("BUILD.bazel", rctx.read(Label("@toolchains_llvm//toolchain:BUILD.llvm_repo.tpl")).format(
        LLVM_VERSION = rctx.attr.llvm_version.split(".")[0],
    ) + _RUNTIMES)

llvm_distribution = repository_rule(
    implementation = _llvm_distribution_impl,
    doc = "The build's LLVM from an archive of bazel/tools/llvm_archive.sh (see the file's documentation).",
    attrs = {
        "llvm_version": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
        "urls": attr.string_list(mandatory = True),
    },
)
