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
bin=${0%/*}
lib="$bin/../../+deb_sysroot+mold_runtime/usr/lib/x86_64-linux-gnu"
exec "$lib/ld-linux-x86-64.so.2" --library-path "$lib" --argv0 "$0" "$bin/../libexec/mold-real" "$@"
"""

def _mold_linker_impl(rctx):
    rctx.download_and_extract(url = rctx.attr.url, sha256 = rctx.attr.sha256, stripPrefix = rctx.attr.strip_prefix)
    rctx.rename("bin/mold", "libexec/mold-real")
    rctx.delete("bin/ld.mold")
    rctx.file("bin/mold", _WRAPPER, executable = True)
    rctx.file("bin/ld.mold", _WRAPPER, executable = True)
    rctx.file("BUILD.bazel", """filegroup(name = "files", srcs = glob(["bin/*", "libexec/*"]), visibility = ["//visibility:public"])
exports_files(["bin/mold"])
""")

mold_linker = repository_rule(
    implementation = _mold_linker_impl,
    attrs = {
        "url": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
    },
)
