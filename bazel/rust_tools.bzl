# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""rustc's shared libraries from rules_rust's nightly, without the prebuilt standard library: for the toolchains with a
standard library built from source (bazel/rust). rules_rust's own rustc_lib also holds the prebuilt std's metadata
(.rmeta), which would compete with the std from source in the toolchain's sysroot. rules_rust lays out the sysroot
relative to the repository of each file, so the libraries are links in a repository of their own."""

def _patterns(host_triple):
    return [
        "bin/*.so",
        "lib/*.so*",
        "lib/rustlib/%s/codegen-backends/*.so" % host_triple,
        # Not the dylib of the prebuilt std (libstd-*.so) next to LLVM.
        "lib/rustlib/%s/lib/libLLVM*.so*" % host_triple,
    ]

def _rustc_libraries_impl(rctx):
    tools = rctx.path(rctx.attr.tools_build_file).dirname
    patterns = _patterns(rctx.attr.host_triple)
    result = rctx.execute(["sh", "-c", "cd '{}' && ls -d {} 2>/dev/null || true".format(tools, " ".join(patterns))])
    for relative in result.stdout.splitlines():
        rctx.symlink(tools.get_child(relative), relative)
    rctx.file("BUILD.bazel", """filegroup(
    name = "rustc_lib",
    srcs = glob({}, allow_empty = True),
    visibility = ["//visibility:public"],
)
""".format(patterns))

rustc_libraries = repository_rule(
    implementation = _rustc_libraries_impl,
    doc = "rustc's shared libraries without the prebuilt std (see the file's documentation).",
    attrs = {
        # The triple of the machine that runs rustc (x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu).
        "host_triple": attr.string(mandatory = True),
        # The BUILD.bazel of rules_rust's toolchain repository.
        "tools_build_file": attr.label(mandatory = True, allow_single_file = True),
    },
)
