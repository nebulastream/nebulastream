# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Nautilus' function inlining pass (cmake/NautilusInlining.cmake): an LLVM pass plugin that clang loads when it compiles
the targets of nautilus_inline() in CMake.

The plugin runs inside the toolchain's clang: it is built for the machine that runs the compile actions (cfg = "exec"),
against the LLVM headers of clang's release (@llvm_tools) and against libstdc++, the standard library of clang's
release (@libstdcxx_headers_*), and it does not link LLVM: clang provides its symbols. As the CMake build, with its own
flags, not the toolchain's (libc++ is on every C++ include path of the toolchain).

--//bazel:nautilus_inlining (as NES_ENABLE_NAUTILUS_INLINING): auto (default) applies the pass without a sanitizer and
leaves it out with one; on applies it and fails with a sanitizer; off never applies it.
"""

load("@bazel_tools//tools/cpp:toolchain_utils.bzl", "find_cpp_toolchain", "use_cpp_toolchain")
load("@bazel_skylib//rules:common_settings.bzl", "BuildSettingInfo")

def _include_dir(files, marker):
    """The directory above `marker` (a path suffix) in one of the files."""
    for f in files:
        if f.path.endswith("/" + marker):
            return f.path[:-len(marker) - 1]
    fail("no %s in %s" % (marker, files[:3]))

def _llvm_pass_plugin_impl(ctx):
    cc = find_cpp_toolchain(ctx)
    out = ctx.actions.declare_file("lib%s.so" % ctx.label.name)
    toolchain_files = cc.all_files.to_list()
    mold = [f for f in toolchain_files if f.basename == "ld.mold"]
    if not mold:
        fail("the C++ toolchain has no ld.mold")
    libstdcxx = ctx.files.libstdcxx_headers
    llvm = ctx.files.llvm_headers
    args = ctx.actions.args()
    args.add("--target=" + cc.target_gnu_system_name)
    args.add("--sysroot=" + cc.sysroot)
    args.add_all(["-nostdinc++", "-isystem", _include_dir(libstdcxx, "bits/c++config.h").rsplit("/", 1)[0]])
    args.add_all(["-isystem", _include_dir(libstdcxx, "bits/c++config.h")])
    args.add_all(["-isystem", _include_dir(llvm, "llvm/Config/llvm-config.h")])
    args.add_all(["-I" + h.dirname for h in ctx.files.hdrs], uniquify = True)
    # LLVM_DEFINITIONS of LLVM's CMake package; LLVM's release is built without RTTI.
    args.add_all(["-std=c++17", "-O2", "-fPIC", "-fno-rtti", "-D_GNU_SOURCE", "-D__STDC_CONSTANT_MACROS"])
    args.add_all(["-D__STDC_FORMAT_MACROS", "-D__STDC_LIMIT_MACROS", "-Wno-unused-parameter"])
    # A shared object without LLVM, libstdc++ or an unwinder: clang has them.
    args.add_all(["-shared", "-nostdlib++", "-rtlib=compiler-rt", "-unwindlib=none"])
    args.add_all(["-fuse-ld=mold", "-B" + mold[0].dirname, "-o", out])
    args.add_all(ctx.files.srcs)
    ctx.actions.run(
        executable = cc.compiler_executable,
        arguments = [args],
        inputs = depset(ctx.files.srcs + ctx.files.hdrs + libstdcxx + llvm, transitive = [cc.all_files]),
        outputs = [out],
        mnemonic = "LlvmPassPlugin",
        progress_message = "Building the LLVM pass plugin %{label}",
    )
    return [DefaultInfo(files = depset([out]))]

llvm_pass_plugin = rule(
    implementation = _llvm_pass_plugin_impl,
    doc = "An LLVM pass plugin for the toolchain's clang (-fpass-plugin), built for the target of its configuration.",
    attrs = {
        "srcs": attr.label_list(allow_files = [".cpp"]),
        "hdrs": attr.label_list(allow_files = [".h", ".hpp"]),
        "libstdcxx_headers": attr.label(default = "//bazel:libstdcxx_headers"),
        "llvm_headers": attr.label(default = "//bazel:llvm_headers"),
    },
    toolchains = use_cpp_toolchain(),
    fragments = ["cpp"],
)

def _exec_plugin_impl(ctx):
    inlining = ctx.attr._inlining[BuildSettingInfo].value
    sanitizer = ctx.attr._sanitizer[BuildSettingInfo].value
    if inlining == "on" and sanitizer != "none":
        fail("--//bazel:nautilus_inlining=on: Nautilus function inlining is not supported with sanitizers " +
             "(--//bazel:sanitizer=%s); leave it at auto or set it to off." % sanitizer)
    return [DefaultInfo(files = depset(ctx.files.plugin))]

exec_plugin = rule(
    implementation = _exec_plugin_impl,
    doc = "The plugin, built for the machine that runs the compile actions that load it.",
    attrs = {
        "plugin": attr.label(cfg = "exec", allow_single_file = True),
        "_inlining": attr.label(default = "//bazel:nautilus_inlining"),
        "_sanitizer": attr.label(default = "//bazel:sanitizer"),
    },
)

_PLUGIN = "//bazel:nautilus_inlining_pass"

_PASS = ["-fpass-plugin=$(execpath %s)" % _PLUGIN]

# For the targets of nautilus_inline() (cmake_to_bazel.py writes them): the pass where it applies, and the plugin as an
# input of the compile actions (so remote workers have it, and it is part of their cache keys). With on and a sanitizer,
# the plugin's rule fails (exec_plugin).
def _when_applied(value):
    return select({
        "//bazel:nautilus_inlining_auto": value,
        "//bazel:nautilus_inlining_on": value,
        "//bazel:nautilus_inlining_on_address": value,
        "//bazel:nautilus_inlining_on_undefined": value,
        "//bazel:nautilus_inlining_on_thread": value,
        "//conditions:default": [],
    })

NAUTILUS_INLINING_COPTS = _when_applied(_PASS)

NAUTILUS_INLINING_INPUTS = _when_applied([_PLUGIN])
