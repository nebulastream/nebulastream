# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""A sysroot from Debian packages: the C and C++ base (glibc, libstdc++, the kernel headers) that the toolchain compiles
and links against, so that builds do not depend on the host's libraries and headers (and can share caches)."""

def _deb_sysroot_impl(rctx):
    # A .deb is an ar archive with data.tar.* inside: unpack each package, then its data into the sysroot.
    for i, (url, integrity) in enumerate(rctx.attr.packages.items()):
        package = "_debs/%d" % i
        rctx.download_and_extract(url = url, integrity = integrity, type = "ar", output = package)
        data = [f for f in rctx.path(package).readdir() if f.basename.startswith("data.tar")]
        if len(data) != 1:
            fail("no data archive in " + url)
        rctx.extract(data[0], output = ".")
    rctx.delete("_debs")
    # Absolute symbolic links (e.g. libgcc_s.so -> /usr/lib/...) point into the host: make them relative to the sysroot.
    result = rctx.execute(["sh", "-c", """
        find . -type l | while read -r link; do
            target=$(readlink "$link")
            case "$target" in
                /*) ln -sfn "$(realpath -m --relative-to="$(dirname "$link")" ".$target")" "$link" ;;
            esac
        done
        # The merged /usr of current distributions: the linker scripts (libc.so) refer to /lib64/ld-linux-x86-64.so.2.
        # (No lib -> usr/lib: clang would find GCC through it and derive header paths that the sandbox does not have.)
        [ -e lib64 ] || ln -s usr/lib64 lib64
    """])
    if result.return_code != 0:
        fail("cannot prepare the sysroot: " + result.stderr)
    rctx.file("BUILD.bazel", """filegroup(
    name = "sysroot",
    srcs = glob(["**"], exclude = ["BUILD.bazel", "WORKSPACE"]),
    visibility = ["//visibility:public"],
)
""")

deb_sysroot = repository_rule(
    implementation = _deb_sysroot_impl,
    doc = "A sysroot of the given Debian packages (URL -> integrity), extracted into one tree.",
    attrs = {
        "packages": attr.string_dict(mandatory = True),
    },
)
