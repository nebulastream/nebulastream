# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Sysroots: the C base (glibc, the kernel headers) that the toolchain compiles and links against, so that builds do not
depend on the host's libraries and headers (and can share caches)."""

_BUILD = """filegroup(
    name = "sysroot",
    srcs = glob(["**"], exclude = ["BUILD.bazel", "WORKSPACE"]),
    visibility = ["//visibility:public"],
)
"""

def _relative(path, start):
    # The path of path relative to the directory start; both relative to the same root, without "..". (In Starlark, not
    # realpath -m: the hosts' tools differ, e.g. macOS has BSD's.)
    parts = [p for p in path.split("/") if p and p != "."]
    base = [p for p in start.split("/") if p and p != "."]
    common = 0
    for i in range(min(len(parts), len(base))):
        if parts[i] != base[i]:
            break
        common = i + 1
    return "/".join([".."] * (len(base) - common) + parts[common:]) or "."

def _relative_linker_scripts(rctx):
    # glibc's linker scripts (libc.so, libm.so, ...) name absolute paths (/lib64/libc.so.6). In the sandbox, the linker
    # does not see the script as part of the sysroot and would take the host's files: make the paths relative to the
    # script (mold resolves them from the script's directory).
    directory = rctx.path("usr/lib64")
    if not directory.exists:
        return
    for entry in directory.readdir():
        if not entry.basename.endswith(".so") or entry.is_dir or entry.realpath.basename != entry.basename:
            continue
        content = rctx.read(entry)
        if content[1:4] == "ELF" or not ("GROUP" in content or "INPUT" in content):
            continue
        words = [w for w in content.replace("(", " ").replace(")", " ").replace("\t", " ").replace("\n", " ").split(" ") if w]
        for word in words:
            if word.startswith("/lib") or word.startswith("/usr/"):
                relative = _relative(word, "usr/lib64")
                for end in [" ", ")", "\n"]:
                    content = content.replace(" " + word + end, " " + relative + end)
        rctx.file(entry, content, executable = False)

def _conda_sysroot_impl(rctx):
    # A .conda package is a zip with pkg-*.tar.zst inside; conda-forge's sysroot packages keep the tree in
    # x86_64-conda-linux-gnu/sysroot.
    for i, (url, sha256) in enumerate(rctx.attr.packages.items()):
        package = "_conda/%d" % i
        rctx.download_and_extract(url = url, sha256 = sha256, type = "zip", output = package)
        data = [f for f in rctx.path(package).readdir() if f.basename.startswith("pkg-")]
        if len(data) != 1:
            fail("no pkg archive in " + url)
        rctx.extract(data[0], output = ".", strip_prefix = rctx.attr.strip_prefix)
    rctx.delete("_conda")
    _relative_linker_scripts(rctx)
    rctx.file("BUILD.bazel", _BUILD)

conda_sysroot = repository_rule(
    implementation = _conda_sysroot_impl,
    doc = "A sysroot of the given conda packages (URL -> sha256), extracted into one tree.",
    attrs = {
        "packages": attr.string_dict(mandatory = True),
        "strip_prefix": attr.string(default = "x86_64-conda-linux-gnu/sysroot"),
    },
)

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
    result = rctx.execute(["sh", "-c", 'find . -type l | while read -r link; do printf "%s\\t%s\\n" "$link" "$(readlink "$link")"; done'])
    if result.return_code != 0:
        fail("cannot list the symbolic links: " + result.stderr)
    for line in result.stdout.splitlines():
        link, target = line.split("\t")
        if target.startswith("/"):
            directory = link.rsplit("/", 1)[0]
            result = rctx.execute(["ln", "-sfn", _relative(target, directory), link])
            if result.return_code != 0:
                fail("cannot relink {}: {}".format(link, result.stderr))

    # The merged /usr of current distributions: the linker scripts (libc.so) refer to /lib64/ld-linux-x86-64.so.2.
    # (No lib -> usr/lib: clang would find GCC through it and derive header paths that the sandbox does not have.)
    if not rctx.path("lib64").exists:
        # (ln, not rctx.symlink: that makes the link absolute.)
        rctx.execute(["ln", "-s", "usr/lib64", "lib64"])
    rctx.file("BUILD.bazel", _BUILD)

deb_sysroot = repository_rule(
    implementation = _deb_sysroot_impl,
    doc = "A sysroot of the given Debian packages (URL -> integrity), extracted into one tree.",
    attrs = {
        "packages": attr.string_dict(mandatory = True),
    },
)
