# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""mold from its release archive, run with its own loader and libraries (@mold_runtime) instead of the host's."""

# The release binary needs shared libraries (libatomic.so.1, libgcc_s.so.1) that a host or a remote worker may not have,
# and that the sysroot of the toolchain (glibc only) does not have either. bin/ld.mold is therefore a script that starts
# the binary with the loader of @mold_runtime, found next to this repository in the execution root.
_WRAPPER = """#!/bin/sh
bin=${{0%/*}}
lib="$bin/../../+deb_sysroot+{runtime}/{runtime_lib}"
exec "$lib/{loader}" --library-path "$lib" --argv0 "$0" "$bin/../libexec/mold-real" "$@"
"""

def _mold_linker_impl(rctx):
    rctx.download_and_extract(url = rctx.attr.url, sha256 = rctx.attr.sha256, stripPrefix = rctx.attr.strip_prefix)
    rctx.rename("bin/mold", "libexec/mold-real")
    rctx.delete("bin/ld.mold")
    wrapper = _WRAPPER.format(runtime = rctx.attr.runtime, runtime_lib = rctx.attr.runtime_lib, loader = rctx.attr.loader)
    rctx.file("bin/mold", wrapper, executable = True)
    rctx.file("bin/ld.mold", wrapper, executable = True)
    rctx.file("BUILD.bazel", """filegroup(name = "files", srcs = glob(["bin/*", "libexec/*"]), visibility = ["//visibility:public"])
exports_files(["bin/mold"])
""")

mold_linker = repository_rule(
    implementation = _mold_linker_impl,
    attrs = {
        # The deb_sysroot repository with mold's libraries (MODULE.bazel), the libraries' directory in it, and the loader.
        "runtime": attr.string(mandatory = True),
        "runtime_lib": attr.string(mandatory = True),
        "loader": attr.string(mandatory = True),
        "url": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
    },
)
