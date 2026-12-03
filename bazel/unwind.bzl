# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""LLVM's libunwind as part of the toolchain, as compiler-rt: compiled from the LLVM sources with the toolchain's clang
against the sysroot, when Bazel fetches the repository.

The unwinder cannot be an ordinary target: Rust's prebuilt standard library links it as -lgcc_s, in every Rust link,
including the tools that Bazel runs during the build. The repository holds libunwind.a (clang's -unwindlib=libunwind
finds it) and libgcc_s.so, a linker script that points -lgcc_s at it. The toolchain puts the directory on the library
path (MODULE.bazel). The flags follow libunwind/CMakeLists.txt and libunwind/src/CMakeLists.txt for Linux x86_64."""

_SOURCES = {
    "libunwind.cpp": ["-std=c++17", "-fno-exceptions", "-fno-rtti", "-nostdinc++"],
    "Unwind-EHABI.cpp": ["-std=c++17", "-fno-exceptions", "-fno-rtti", "-nostdinc++"],
    "UnwindLevel1.c": ["-std=c99", "-fexceptions"],
    "UnwindLevel1-gcc-ext.c": ["-std=c99", "-fexceptions"],
    "Unwind-sjlj.c": ["-std=c99", "-fexceptions"],
    "UnwindRegistersRestore.S": [],
    "UnwindRegistersSave.S": [],
}

_FLAGS = [
    "--target=x86_64-unknown-linux-gnu",
    "-O2",
    "-g",
    "-fPIC",
    "-funwind-tables",
    "-fno-omit-frame-pointer",
    "-D_LIBUNWIND_IS_NATIVE_ONLY",
    "-DNDEBUG",
    "-Wno-unused-command-line-argument",
]

def _unwind_library_impl(rctx):
    clang = rctx.path(rctx.attr.clang)
    ar = rctx.path(rctx.attr.ar)
    sysroot = rctx.path(rctx.attr.sysroot).dirname
    libunwind = rctx.path(rctx.attr.libunwind_cmake).dirname
    rctx.file("obj/.keep", "")
    objects = []
    for source, flags in _SOURCES.items():
        obj = "obj/" + source + ".o"
        result = rctx.execute([clang] + _FLAGS + flags + [
            "--sysroot=" + str(sysroot),
            "-I" + str(libunwind) + "/include",
            "-c",
            str(libunwind) + "/src/" + source,
            "-o",
            obj,
        ])
        if result.return_code != 0:
            fail("cannot compile libunwind's {}:\n{}".format(source, result.stderr))
        objects.append(obj)
    result = rctx.execute([ar, "rcsD", "libunwind.a"] + objects)
    if result.return_code != 0:
        fail("cannot archive libunwind: " + result.stderr)
    rctx.delete("obj")

    # Rust's standard library: -Wl,-Bdynamic -lgcc_s. The linker searches the library path for the script's -lunwind and
    # takes libunwind.a, statically.
    rctx.file("libgcc_s.so", "/* GNU ld script: LLVM's libunwind (bazel/unwind.bzl) in place of libgcc_s. */\nINPUT(-lunwind)\n")
    rctx.file("BUILD.bazel", """filegroup(
    name = "files",
    srcs = ["libunwind.a", "libgcc_s.so"],
    visibility = ["//visibility:public"],
)

exports_files(["libunwind.a", "libgcc_s.so"])
""")

unwind_library = repository_rule(
    implementation = _unwind_library_impl,
    doc = "LLVM's libunwind, compiled with the toolchain's clang against the sysroot (see the file's documentation).",
    attrs = {
        "ar": attr.label(mandatory = True, allow_single_file = True),
        "clang": attr.label(mandatory = True, allow_single_file = True),
        # A file in the LLVM sources' libunwind directory.
        "libunwind_cmake": attr.label(mandatory = True, allow_single_file = True),
        # A file at the root of the sysroot.
        "sysroot": attr.label(mandatory = True, allow_single_file = True),
    },
)
