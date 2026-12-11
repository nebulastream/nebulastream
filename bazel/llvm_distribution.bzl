# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The part of an LLVM release that the C++ toolchain uses, as its toolchain root (llvm.toolchain_root in MODULE.bazel).

The release unpacks to 12 GB, mostly MLIR's, Flang's and LLVM's development tools and libraries. The toolchain needs
clang, the LLVM binutils, clang's resource directory (compiler-rt, the sanitizers' runtimes) and the files that
toolchains_llvm's BUILD file names. This rule extracts only those (about 0.9 GB): less to unpack on every host, smaller
vendor directories (docker/bazel), and smaller input trees of the actions. The BUILD file is toolchains_llvm's own
(BUILD.llvm_repo.tpl), as for its downloaded distributions."""

# Paths in the release (directories with their contents). Symbolic links stay links: their targets are listed too.
_KEEP = [
    "bin/clang",
    "bin/clang++",
    "bin/clang-cpp",
    "bin/clang-{major}",
    "bin/llvm-ar",
    "bin/llvm-ranlib",
    "bin/llvm-as",
    "bin/llvm-nm",
    "bin/llvm-objcopy",
    "bin/llvm-strip",
    "bin/llvm-install-name-tool",
    "bin/llvm-objdump",
    "bin/llvm-readobj",
    "bin/llvm-readelf",
    "bin/llvm-dwp",
    "bin/llvm-profdata",
    "bin/llvm-cov",
    # The sanitizers' stack traces.
    "bin/llvm-symbolizer",
    # Formatting and checks of the sources, and the language server.
    "bin/clang-tidy",
    "bin/clangd",
    "bin/clang-apply-replacements",
    "bin/clang-format",
    "bin/git-clang-format",
    # clang's resource directory: builtin headers, compiler-rt, the sanitizers' runtimes.
    "lib/clang",
    # Named by toolchains_llvm's BUILD file (the build takes libc++'s headers from the LLVM sources).
    "include/c++",
    "include/{triple}/c++",
    "share",
]

def _llvm_distribution_impl(rctx):
    major = rctx.attr.llvm_version.split(".")[0]
    rctx.download(url = rctx.attr.urls, sha256 = rctx.attr.sha256, output = "_release.tar.xz")
    members = [rctx.attr.strip_prefix + "/" + p.format(major = major, triple = rctx.attr.triple) for p in _KEEP]
    # tar (GNU's or BSD's, which read xz) extracts the members only, without writing the rest of the release.
    result = rctx.execute(["tar", "-xJf", "_release.tar.xz", "--strip-components=1"] + members, timeout = 3600)
    if result.return_code != 0:
        fail("cannot extract the LLVM release:\n" + result.stderr)
    rctx.delete("_release.tar.xz")
    # lld: the build links with mold (MODULE.bazel), but toolchains_llvm's linker files name bin/ld.lld and
    # bin/ld64.lld. Stubs instead of lld's 190 MB, which would be an input of every link.
    for linker in ["ld.lld", "ld64.lld"]:
        rctx.file("bin/" + linker, "#!/bin/sh\necho 'lld is not part of this toolchain (bazel/llvm_distribution.bzl): it links with mold.' >&2\nexit 1\n")
    rctx.file("BUILD.bazel", rctx.read(Label("@toolchains_llvm//toolchain:BUILD.llvm_repo.tpl")).format(
        LLVM_VERSION = major,
    ))

llvm_distribution = repository_rule(
    implementation = _llvm_distribution_impl,
    doc = "The part of an LLVM release that the toolchain uses (see the file's documentation).",
    attrs = {
        "llvm_version": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
        # The release's target triple (its include/<triple>/c++).
        "triple": attr.string(mandatory = True),
        "urls": attr.string_list(mandatory = True),
    },
)

# The files of the runtimes' compiler on a host (bazel/runtimes.bzl): clang, the archiver and clang's builtin headers,
# which clang finds next to its real path.
_HOST_KEEP = [
    "bin/clang",
    "bin/clang-{major}",
    "bin/llvm-ar",
    "lib/clang/{major}/include",
]

def _llvm_host_tools_impl(rctx):
    major = rctx.attr.llvm_version.split(".")[0]
    rctx.download(url = rctx.attr.urls, sha256 = rctx.attr.sha256, output = "_release.tar.xz")
    members = [rctx.attr.strip_prefix + "/" + p.format(major = major) for p in _HOST_KEEP]
    result = rctx.execute(["tar", "-xJf", "_release.tar.xz", "--strip-components=1"] + members, timeout = 3600)
    if result.return_code != 0:
        fail("cannot extract the LLVM release:\n" + result.stderr)
    rctx.delete("_release.tar.xz")
    rctx.file("BUILD.bazel", 'exports_files(["bin/clang", "bin/llvm-ar"])\n')

llvm_host_tools = repository_rule(
    implementation = _llvm_host_tools_impl,
    doc = "The runtimes' compiler for hosts that cannot run the toolchain's clang (Linux x86_64): clang and llvm-ar of an LLVM release.",
    attrs = {
        "llvm_version": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
        "urls": attr.string_list(mandatory = True),
    },
)
