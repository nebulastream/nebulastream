# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""native-image --shared (GraalVM): a Java jar as a native library, as nes-calcite/CMakeLists.txt builds the planner.

native-image compiles and links with the C++ toolchain's compiler (not the host's gcc).
"""

load("@rules_cc//cc:find_cc_toolchain.bzl", "find_cc_toolchain", "use_cc_toolchain")
load("@rules_cc//cc/common:cc_info.bzl", "CcInfo")

def _native_shared_library_impl(ctx):
    name = ctx.attr.library_name
    library = ctx.actions.declare_file("native/" + name + ".so")
    headers = [ctx.actions.declare_file("native/" + h) for h in [
        name + ".h",
        name + "_dynamic.h",
        "graal_isolate.h",
        "graal_isolate_dynamic.h",
    ]]
    native_image = ctx.file._native_image
    cc_toolchain = find_cc_toolchain(ctx)
    # native-image links -lz: zlib from source (@zlib), as libz.a in a directory on the library path.
    zlib = [
        library.pic_static_library or library.static_library
        for linker_input in ctx.attr._zlib[CcInfo].linking_context.linker_inputs.to_list()
        for library in linker_input.libraries
    ][0]
    ctx.actions.run_shell(
        outputs = [library] + headers,
        inputs = depset([ctx.file.jar, ctx.file._unwind, zlib], transitive = [ctx.attr._graalvm[DefaultInfo].files, cc_toolchain.all_files]),
        command = """
            set -e
            out=$(pwd)/{out_dir}
            # native-image keeps its caches and temporary files in HOME.
            export HOME=$(mktemp -d)
            mkdir -p "$HOME/zlib" && ln -s "$(pwd)/{zlib}" "$HOME/zlib/libz.a"
            {native_image} --shared --silent -cp {jar} -o "$out/{name}" \\
                --native-compiler-path="$(pwd)/{compiler}" \\
                --native-compiler-options=--sysroot="$(pwd)/{sysroot}" \\
                --native-compiler-options=-fuse-ld=mold --native-compiler-options=-B"$(pwd)/{mold}" \\
                --native-compiler-options=-rtlib=compiler-rt --native-compiler-options=-unwindlib=libunwind \\
                --native-compiler-options=-L"$(pwd)/{unwind}" --native-compiler-options=-L"$HOME/zlib"
        """.format(
            compiler = cc_toolchain.compiler_executable,
            mold = ctx.file._mold.dirname,
            # native-image runs the compiler itself, without the flags of the toolchain: it would use the host's headers.
            sysroot = cc_toolchain.sysroot,
            # As the toolchain's links (MODULE.bazel): compiler-rt and LLVM's libunwind, as the sysroot has no libgcc.
            unwind = ctx.file._unwind.dirname,
            zlib = zlib.path,
            out_dir = library.dirname,
            native_image = native_image.path,
            jar = ctx.file.jar.path,
            name = name,
        ),
        mnemonic = "NativeImage",
        progress_message = "Compiling %{label} into a native library (GraalVM native-image)",
        # About 1.5 minutes and 9 GB of memory (nes-calcite/CMakeLists.txt).
        execution_requirements = {"resources:memory": "9216"},
        use_default_shell_env = True,
    )
    return [
        DefaultInfo(files = depset([library])),
        OutputGroupInfo(headers = depset(headers)),
    ]

native_shared_library = rule(
    implementation = _native_shared_library_impl,
    doc = "The jar as a native shared library; its headers are the output group 'headers'.",
    attrs = {
        "jar": attr.label(allow_single_file = [".jar"], mandatory = True),
        "library_name": attr.string(mandatory = True, doc = "The file name without .so, e.g. libnes-calcite-planner."),
        "_graalvm": attr.label(default = "@graalvm//:files"),
        "_native_image": attr.label(default = "@graalvm//:native_image", allow_single_file = True),
        "_mold": attr.label(default = "@mold//:bin/mold", allow_single_file = True),
        "_zlib": attr.label(default = "@zlib"),
        "_unwind": attr.label(default = "@llvm_unwind//:libunwind.a", allow_single_file = True),
    },
    toolchains = use_cc_toolchain(),
    fragments = ["cpp"],
)
