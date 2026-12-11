# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""LLVM's runtimes as part of the toolchain: libunwind and, for targets other than the LLVM release's, compiler-rt (the
builtins, crtbegin.o and crtend.o). The toolchain's clang compiles them from the LLVM sources against the target's
sysroot, when Bazel fetches the repository.

They cannot be ordinary targets: every link needs them, including the links of the tools that Bazel runs during the
build, and Rust's prebuilt standard library links the unwinder as -lgcc_s. The repository holds:

- libunwind.a (clang's -unwindlib=libunwind finds it) and libgcc_s.so, a linker script that points -lgcc_s at it. The
  toolchain puts the directory on the library path (MODULE.bazel).
- With compiler_rt: the layout of an LLVM release for the target (lib/clang/<version>/lib/<triple>/, the builtin
  headers in lib/clang/<version>/include), as llvm.target_toolchain_root of the toolchain (MODULE.bazel). The toolchain
  takes the resource directory (-resource-dir) of the target from it.

The flags follow libunwind/src/CMakeLists.txt and compiler-rt/lib/builtins/CMakeLists.txt for Linux."""

_UNWIND_SOURCES = {
    "libunwind.cpp": ["-std=c++17", "-fno-exceptions", "-fno-rtti", "-nostdinc++"],
    "Unwind-EHABI.cpp": ["-std=c++17", "-fno-exceptions", "-fno-rtti", "-nostdinc++"],
    "UnwindLevel1.c": ["-std=c99", "-fexceptions"],
    "UnwindLevel1-gcc-ext.c": ["-std=c99", "-fexceptions"],
    "Unwind-sjlj.c": ["-std=c99", "-fexceptions"],
    "UnwindRegistersRestore.S": [],
    "UnwindRegistersSave.S": [],
}

_UNWIND_FLAGS = [
    "-O2",
    "-g",
    "-fPIC",
    "-funwind-tables",
    "-fno-omit-frame-pointer",
    "-D_LIBUNWIND_IS_NATIVE_ONLY",
    "-DNDEBUG",
]

# compiler-rt/lib/builtins/CMakeLists.txt: GENERIC_SOURCES, the sources of hosted targets, GENERIC_TF_SOURCES and
# BF16_SOURCES. Not atomic.c (COMPILER_RT_EXCLUDE_ATOMIC_BUILTIN is on by default).
_BUILTINS_GENERIC = """
absvdi2.c absvsi2.c absvti2.c adddf3.c addsf3.c addvdi3.c addvsi3.c addvti3.c apple_versioning.c ashldi3.c ashlti3.c
ashrdi3.c ashrti3.c bswapdi2.c bswapsi2.c clzdi2.c clzsi2.c clzti2.c cmpdi2.c cmpti2.c comparedf2.c comparesf2.c ctzdi2.c
ctzsi2.c ctzti2.c divdc3.c divdf3.c divdi3.c divmoddi4.c divmodsi4.c divmodti4.c divsc3.c divsf3.c divsi3.c divti3.c
extendsfdf2.c extendhfsf2.c extendhfdf2.c ffsdi2.c ffssi2.c ffsti2.c fixdfdi.c fixdfsi.c fixdfti.c fixsfdi.c fixsfsi.c
fixsfti.c fixunsdfdi.c fixunsdfsi.c fixunsdfti.c fixunssfdi.c fixunssfsi.c fixunssfti.c floatdidf.c floatdisf.c
floatsidf.c floatsisf.c floattidf.c floattisf.c floatundidf.c floatundisf.c floatunsidf.c floatunsisf.c floatuntidf.c
floatuntisf.c fp_mode.c int_util.c lshrdi3.c lshrti3.c moddi3.c modsi3.c modti3.c muldc3.c muldf3.c muldi3.c mulodi4.c
mulosi4.c muloti4.c mulsc3.c mulsf3.c multi3.c mulvdi3.c mulvsi3.c mulvti3.c negdf2.c negdi2.c negsf2.c negti2.c
negvdi2.c negvsi2.c negvti2.c os_version_check.c paritydi2.c paritysi2.c parityti2.c popcountdi2.c popcountsi2.c
popcountti2.c powidf2.c powisf2.c subdf3.c subsf3.c subvdi3.c subvsi3.c subvti3.c trampoline_setup.c truncdfhf2.c
truncdfsf2.c truncsfhf2.c ucmpdi2.c ucmpti2.c udivdi3.c udivmoddi4.c udivmodsi4.c udivmodti4.c udivsi3.c udivti3.c
umoddi3.c umodsi3.c umodti3.c
emutls.c enable_execute_stack.c eprintf.c gcc_personality_v0.c clear_cache.c
addtf3.c comparetf2.c divtc3.c divtf3.c extenddftf2.c extendhftf2.c extendsftf2.c fixtfdi.c fixtfsi.c fixtfti.c
fixunstfdi.c fixunstfsi.c fixunstfti.c floatditf.c floatsitf.c floattitf.c floatunditf.c floatunsitf.c floatuntitf.c
multc3.c multf3.c powitf2.c subtf3.c trunctfdf2.c trunctfhf2.c trunctfsf2.c
extendbfsf2.c truncdfbf2.c truncxfbf2.c truncsfbf2.c trunctfbf2.c
""".replace("\n", " ").split(" ")

# aarch64_SOURCES; an architecture's file replaces the generic file of the same name. Without the SME routines (only
# code for SME uses them).
_BUILTINS_ARCH = {
    "aarch64": ["cpu_model/aarch64.c", "aarch64/fp_mode.c", "aarch64/emupac.cpp"],
}

_BUILTINS_FLAGS = [
    "-O2",
    "-g",
    "-fPIC",
    "-fno-builtin",
    "-fvisibility=hidden",
    "-DVISIBILITY_HIDDEN",
    "-fomit-frame-pointer",
    "-nostdinc++",
    "-DCOMPILER_RT_HAS_FLOAT16",
    "-DHAS_ASM_LSE",
]

_CRT_FLAGS = ["-O2", "-std=c11", "-DCRT_HAS_INITFINI_ARRAY", "-DEH_USE_FRAME_REGISTRY", "-fPIC", "-Wno-pedantic"]

def _outline_atomics():
    # The outline atomics of AArch64 (-moutline-atomics, clang's default on Linux): lse.S, once per operation, size and
    # memory model.
    return [
        (pat, size, model)
        for pat in ["cas", "swp", "ldadd", "ldclr", "ldeor", "ldset"]
        for size in [1, 2, 4, 8, 16]
        for model in [1, 2, 3, 4, 5]
        if pat == "cas" or size != 16
    ]

def _shell_quote(s):
    return "'" + s.replace("'", "'\\''") + "'"

def _llvm_runtimes_impl(rctx):
    # Repository rules run on the host, and the toolchain's clang is a Linux x86_64 binary. Other hosts (macOS, Linux on
    # ARM) take the clang of LLVM's release for the host, of the same version (host_tools).
    os = "macos" if rctx.os.name.startswith("mac") else "linux" if rctx.os.name.startswith("linux") else rctx.os.name
    cpu = {"amd64": "x86_64", "arm64": "aarch64"}.get(rctx.os.arch, rctx.os.arch)
    host = os + "-" + cpu
    if host == "linux-x86_64":
        clang = rctx.path(rctx.attr.clang)
        ar = rctx.path(rctx.attr.ar)
    elif host in rctx.attr.host_tools:
        tools = rctx.path(rctx.attr.host_tools[host]).dirname
        clang = tools.get_child("bin/clang")
        ar = tools.get_child("bin/llvm-ar")
    else:
        fail("no clang for {} hosts (host_tools in MODULE.bazel)".format(host))
    sysroot = rctx.path(rctx.attr.sysroot).dirname
    llvm = rctx.path(rctx.attr.llvm_sources).dirname.dirname
    target = rctx.attr.target
    arch = target.split("-")[0]
    common = [
        "--target=" + target,
        "--sysroot=" + str(sysroot),
        "-Wno-unused-command-line-argument",
        # The same objects on every host (the paths of the sources are in the debug information).
        "-ffile-prefix-map=%s=llvm-project" % llvm,
        "-ffile-prefix-map=%s=sysroot" % sysroot,
        "-ffile-prefix-map=%s=." % rctx.path("."),
        # clang's builtin headers (stddef.h, ...): in the installation of the host's clang, by its real path.
        "-ffile-prefix-map=%s=llvm" % clang.realpath.dirname.dirname,
        "-ffile-prefix-map=%s=llvm" % clang.dirname.dirname,
    ]

    # The compile commands, one script each, run in parallel below.
    commands = []

    def compile(source, flags, obj):
        commands.append(" ".join([_shell_quote(str(clang))] + [_shell_quote(f) for f in common + flags] + [
            "-c",
            _shell_quote(str(source)),
            "-o",
            _shell_quote(obj),
        ]))
        return obj

    unwind = llvm.get_child("libunwind")
    unwind_objects = [
        compile(unwind.get_child("src").get_child(source), _UNWIND_FLAGS + flags + ["-I" + str(unwind) + "/include"], "obj/unwind/" + source + ".o")
        for source, flags in _UNWIND_SOURCES.items()
    ]

    # libgcc_s also has __gcc_personality_v0, the personality of C code with cleanups (e.g. TSan's instrumentation): the
    # replacement below takes it from compiler-rt.
    builtins_dir = llvm.get_child("compiler-rt/lib/builtins")
    # (int_util.c: its abort handler.)
    personality_objects = [
        compile(builtins_dir.get_child(source + ".c"), _BUILTINS_FLAGS + ["-I" + str(builtins_dir)], "obj/personality/%s.o" % source)
        for source in ["gcc_personality_v0", "int_util"]
    ]

    builtins_objects = []
    crt_objects = {}
    if rctx.attr.compiler_rt:
        if arch not in _BUILTINS_ARCH:
            fail("no compiler-rt sources for " + arch)
        builtins = llvm.get_child("compiler-rt/lib/builtins")
        flags = _BUILTINS_FLAGS + ["-I" + str(builtins), "-I" + str(llvm.get_child("third-party/siphash/include"))]
        overridden = [source.split("/")[-1].rsplit(".", 1)[0] for source in _BUILTINS_ARCH[arch]]
        sources = [s for s in _BUILTINS_GENERIC if s and s.rsplit(".", 1)[0] not in overridden] + _BUILTINS_ARCH[arch]
        for source in sources:
            extra = ["-std=c++17", "-fno-exceptions", "-fno-rtti"] if source.endswith(".cpp") else []
            builtins_objects.append(compile(builtins.get_child(source), flags + extra, "obj/builtins/" + source.replace("/", "_") + ".o"))
        if arch == "aarch64":
            lse = builtins.get_child("aarch64/lse.S")
            for pat, size, model in _outline_atomics():
                builtins_objects.append(compile(lse, flags + [
                    "-DL_" + pat,
                    "-DSIZE=%d" % size,
                    "-DMODEL=%d" % model,
                ], "obj/builtins/outline_atomic_%s%d_%d.o" % (pat, size, model)))
        for crt in ["crtbegin", "crtend"]:
            crt_objects[crt] = compile(builtins.get_child(crt + ".c"), _CRT_FLAGS, "obj/crt/" + crt + ".o")

    rctx.file("obj/unwind/.keep", "")
    rctx.file("obj/personality/.keep", "")
    rctx.file("obj/builtins/.keep", "")
    rctx.file("obj/crt/.keep", "")
    for i, command in enumerate(commands):
        rctx.file("obj/commands/%d.sh" % i, command + "\n", executable = False)
    result = rctx.execute(["sh", "-c", "ls obj/commands/*.sh | xargs -P \"$(getconf _NPROCESSORS_ONLN)\" -n 1 sh"])
    if result.return_code != 0:
        fail("cannot compile LLVM's runtimes for {}:\n{}{}".format(target, result.stdout, result.stderr))

    def archive(name, objects):
        # The GNU format on every host: llvm-ar's default is the host's (BSD's on macOS).
        result = rctx.execute([ar, "--format=gnu", "rcsD", name] + objects)
        if result.return_code != 0:
            fail("cannot archive {}: {}".format(name, result.stderr))

    archive("libunwind.a", unwind_objects)
    archive("libgcc_personality.a", personality_objects)

    # Rust's standard library: -Wl,-Bdynamic -lgcc_s. The linker searches the library path for the script's libraries
    # and takes them statically: libunwind.a, and __gcc_personality_v0 (rustc links with -nodefaultlibs, without
    # compiler-rt's builtins).
    rctx.file("libgcc_s.so", "/* GNU ld script: LLVM's libunwind and compiler-rt's __gcc_personality_v0 " +
                             "(bazel/runtimes.bzl) in place of libgcc_s. */\nINPUT(-lunwind -lgcc_personality)\n")

    build = """filegroup(
    name = "files",
    srcs = ["libunwind.a", "libgcc_personality.a", "libgcc_s.so"],
    visibility = ["//visibility:public"],
)

exports_files(["libunwind.a", "libgcc_personality.a", "libgcc_s.so"])
"""

    if rctx.attr.compiler_rt:
        # The layout of an LLVM release (toolchains_llvm's BUILD.llvm_repo.tpl): the resource directory with the
        # builtins, crtbegin.o and crtend.o of the target, and clang's builtin headers, which do not depend on the
        # target.
        version = rctx.path(rctx.attr.clang_include).dirname.dirname.basename
        resource = "lib/clang/%s" % version
        runtime = "%s/lib/%s" % (resource, target)
        rctx.file(runtime + "/.keep", "")
        archive(runtime + "/libclang_rt.builtins.a", builtins_objects)
        for crt, obj in crt_objects.items():
            rctx.execute(["cp", obj, "%s/clang_rt.%s.o" % (runtime, crt)])
        result = rctx.execute(["cp", "-RL", str(rctx.path(rctx.attr.clang_include).dirname), resource + "/include"])
        if result.return_code != 0:
            fail("cannot copy clang's builtin headers: " + result.stderr)
        rctx.delete(runtime + "/.keep")

        # The toolchain's C++ headers: none, libc++ comes from the LLVM sources (//third_party/libcxx).
        rctx.file("include/c++/v1/.keep", "")
        build += """
filegroup(
    name = "cxx_builtin_include",
    srcs = ["include/c++", "{resource}/include"],
    visibility = ["//visibility:public"],
)

filegroup(
    name = "include",
    srcs = glob(["include/**", "{resource}/include/**"]),
    visibility = ["//visibility:public"],
)

filegroup(
    name = "lib",
    srcs = ["{resource}/lib"],
    visibility = ["//visibility:public"],
)

filegroup(
    name = "lib_legacy",
    srcs = glob(["{resource}/lib/**"]),
    visibility = ["//visibility:public"],
)
""".format(resource = resource)

    rctx.delete("obj")
    rctx.file("BUILD.bazel", build)

llvm_runtimes = repository_rule(
    implementation = _llvm_runtimes_impl,
    doc = "LLVM's runtimes for a target, compiled with the toolchain's clang against the sysroot (see the file's documentation).",
    attrs = {
        "ar": attr.label(mandatory = True, allow_single_file = True),
        "clang": attr.label(mandatory = True, allow_single_file = True),
        # A file in lib/clang/<version>/include of the LLVM release, for the builtin headers.
        "clang_include": attr.label(allow_single_file = True),
        # Build compiler-rt too, for a target whose runtimes the LLVM release does not have.
        "compiler_rt": attr.bool(default = False),
        # A file in a top-level directory of the LLVM sources.
        "llvm_sources": attr.label(mandatory = True, allow_single_file = True),
        # A file at the root of the sysroot.
        "sysroot": attr.label(mandatory = True, allow_single_file = True),
        # The target triple.
        "target": attr.string(mandatory = True),
        # The clang and llvm-ar of other hosts than Linux x86_64: <os>-<arch> (macos-aarch64, linux-aarch64) to a file at the
        # root of an llvm_host_tools repository (bazel/llvm_distribution.bzl).
        "host_tools": attr.string_keyed_label_dict(),
    },
)
