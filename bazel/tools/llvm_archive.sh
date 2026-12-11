#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Makes the archives of the build's LLVM (@llvm_distribution and @llvm_tools in MODULE.bazel) from LLVM's releases for
# Linux x86_64 and aarch64:
#
#   bazel/tools/llvm_archive.sh <output directory> [<x86_64 release .tar.xz> <aarch64 release .tar.xz>]
#
# Without the release archives, it downloads them. Runs on Linux x86_64 (it runs the release's llvm-ar).
#
# llvm-<version>-nes<n>-linux-x86_64.tar.xz, the toolchain: clang and the LLVM binutils for x86_64 hosts, clang's builtin
# headers, and the runtimes of both targets, so that no host compiles anything:
#   - lib/clang/<major>/lib/<triple>/: compiler-rt (builtins, crtbegin/crtend, the sanitizers' runtimes);
#   - lib/<triple>/: libunwind.a, libgcc_personality.a (compiler-rt's __gcc_personality_v0) and libgcc_s.so, a linker
#     script that points -lgcc_s at both (Rust's standard library links -lgcc_s).
# libc++ and Rust's standard library are not part of it: the build compiles them per configuration (sanitizers).
#
# llvm-tools-<version>-nes<n>-linux-x86_64.tar.xz: clang-tidy, clangd, clang-format, clang-apply-replacements and
# git-clang-format with the builtin headers, for //:format and --config=tidy only.
#
# A new LLVM version, or a change here: raise NES_REVISION, run the script, upload both archives as a release of
# github.com/nebulastream/clang-binaries (tag llvm-<version>-nes<n>) and update urls and sha256 in MODULE.bazel.
set -euo pipefail

LLVM_VERSION=22.1.2
NES_REVISION=1
X86_64_SHA256=ff32497b6801267ee427bc69cdaeecfb2d19578af8c2a942e864c45215f9a2ac
AARCH64_SHA256=cf2e84d965a95954971cafc71d18c0eb38e723c3ac7276286fd5636df4374b3a
RELEASES=https://github.com/llvm/llvm-project/releases/download/llvmorg-$LLVM_VERSION

[ $# -eq 1 ] || [ $# -eq 3 ] || { sed -n '14,31p' "$0" >&2; exit 2; }
out=$(mkdir -p "$1" && cd "$1" && pwd)
major=${LLVM_VERSION%%.*}
work=$(mktemp -d "${TMPDIR:-/tmp}/llvm-archive.XXXXXX")
trap 'rm -rf "$work"' EXIT

release() { # <arch name of the release> <sha256> [<local file>]
    local file=${3:-$work/LLVM-$LLVM_VERSION-Linux-$1.tar.xz}
    [ -n "${3:-}" ] || curl -sSfL -o "$file" "$RELEASES/LLVM-$LLVM_VERSION-Linux-$1.tar.xz"
    echo "$2  $file" | sha256sum -c --quiet - >&2
    echo "$file"
}
x86_64_release=$(release X64 "$X86_64_SHA256" "${2:-}")
aarch64_release=$(release ARM64 "$AARCH64_SHA256" "${3:-}")

extract() { # <release> <arch name of the release> <directory> <member>...
    local archive=$1 prefix=LLVM-$LLVM_VERSION-Linux-$2 directory=$3
    shift 3
    mkdir -p "$directory"
    tar -xJf "$archive" -C "$directory" --strip-components=1 "${@/#/$prefix/}"
}
# Waits for the background jobs; fails if one failed.
wait_all() {
    local job status=0
    for job in $(jobs -p); do wait "$job" || status=1; done
    return $status
}

name=llvm-$LLVM_VERSION-nes$NES_REVISION-linux-x86_64
tools_name=llvm-tools-$LLVM_VERSION-nes$NES_REVISION-linux-x86_64
root=$work/$name
tools=$work/$tools_name

# The toolchain: the files that toolchains_llvm's BUILD file (BUILD.llvm_repo.tpl) and the build use.
extract "$x86_64_release" X64 "$root" \
    bin/clang bin/clang++ bin/clang-cpp "bin/clang-$major" \
    bin/llvm-ar bin/llvm-ranlib bin/llvm-as bin/llvm-nm bin/llvm-objcopy bin/llvm-strip bin/llvm-install-name-tool \
    bin/llvm-objdump bin/llvm-readobj bin/llvm-readelf bin/llvm-dwp bin/llvm-profdata bin/llvm-cov bin/llvm-symbolizer \
    "lib/clang/$major/include" "lib/clang/$major/share" "lib/clang/$major/lib/x86_64-unknown-linux-gnu" \
    lib/x86_64-unknown-linux-gnu/libunwind.a &
extract "$aarch64_release" ARM64 "$root" \
    "lib/clang/$major/lib/aarch64-unknown-linux-gnu" lib/aarch64-unknown-linux-gnu/libunwind.a &
extract "$x86_64_release" X64 "$tools" \
    bin/clang-tidy bin/clangd bin/clang-format bin/clang-apply-replacements bin/git-clang-format "lib/clang/$major/include" &
wait_all

# Not C or C++: Flang's runtime and the ORC runtime.
rm -f "$root/lib/clang/$major/lib/"*/libflang_rt.* "$root/lib/clang/$major/lib/"*/liborc_rt*

for triple in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
    lib=$root/lib/$triple
    objects=$work/objects-$triple
    mkdir -p "$objects"
    # __gcc_personality_v0, the personality of C code with cleanups (e.g. TSan's instrumentation), with int_util.c (its
    # abort handler): libgcc_s has it, LLVM's libunwind does not.
    (cd "$objects" && "$root/bin/llvm-ar" x "$root/lib/clang/$major/lib/$triple/libclang_rt.builtins.a" \
        gcc_personality_v0.c.o int_util.c.o)
    "$root/bin/llvm-ar" --format=gnu rcsD "$lib/libgcc_personality.a" "$objects/gcc_personality_v0.c.o" "$objects/int_util.c.o"
    # Rust's standard library links -Wl,-Bdynamic -lgcc_s; the linker takes the script's libraries statically from the
    # library path (rustc links with -nodefaultlibs, without compiler-rt's builtins).
    printf '%s\n' "/* GNU ld script: LLVM's libunwind and compiler-rt's __gcc_personality_v0 in place of libgcc_s" \
        "   (bazel/tools/llvm_archive.sh). */" "INPUT(-lunwind -lgcc_personality)" > "$lib/libgcc_s.so"
done

# Stubs for the files that toolchains_llvm's toolchain names but the build does not run from it: lld (the build links
# with mold, MODULE.bazel) and the tools of the second archive (@llvm_tools). Without them, every action would have
# lld's and the tools' 470 MB as inputs.
stub() { # <tool> <message>
    printf '#!/bin/sh\necho "%s" >&2\nexit 1\n' "$2" > "$root/bin/$1"
    chmod 755 "$root/bin/$1"
}
for tool in ld.lld ld64.lld; do
    stub "$tool" "lld is not part of this toolchain (bazel/tools/llvm_archive.sh): it links with mold."
done
for tool in clang-format clang-tidy clangd; do
    stub "$tool" "$tool is part of @llvm_tools, not of the toolchain (bazel/tools/llvm_archive.sh)."
done
# No C++ headers: libc++ comes from the LLVM sources (//third_party/libcxx). toolchains_llvm names the directory.
mkdir -p "$root/include/c++/v1"
touch "$root/include/c++/v1/.keep"

pack() { # <directory>
    (cd "$work" && tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -cf - "$(basename "$1")") \
        | xz -9 -T0 > "$out/$(basename "$1").tar.xz"
}
pack "$root" &
pack "$tools" &
wait_all
(cd "$out" && sha256sum "$name.tar.xz" "$tools_name.tar.xz" && du -h "$name.tar.xz" "$tools_name.tar.xz")
