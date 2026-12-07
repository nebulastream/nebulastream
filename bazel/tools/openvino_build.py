# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Writes third_party/openvino/BUILD.openvino.bazel and third_party/openvino/generated/ from a CMake configuration of
OpenVINO with the options of NebulaStream (the CPU plugin, the IR frontend, static, THREADING=SEQ).

Usage: openvino_build.py <OpenVINO source dir> <build dir>

Configure OpenVINO (the source of @openvino in MODULE.bazel) with bazel/tools/openvino_configure.sh first, and
generate the files of the build steps that the targets need (the script does both). The source lists, defines,
include directories and flags come from the CMake File API (cmake_file_api.py):

- Every compile group of a target (sources with the same flags) becomes a cc_library; a target's libraries depend on
  each other and on the libraries of the target's dependencies. Static libraries that only collect object libraries
  (openvino, dnnl) become libraries without sources.
- Generated sources and headers (the CPU plugin's dispatchers, the plugin and frontend registries, oneDNN's
  configuration) are written to third_party/openvino/generated/; genrules copy them into the build. The CPU plugin's
  copies of its kernels for each instruction set (cross-compiled/<ISA>/) compile from the original source instead.
"""
import os
import shutil
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cmake_file_api

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
GENERATED = os.path.join(ROOT, "third_party", "openvino", "generated")
# The libraries that NebulaStream links (third_party/openvino.BUILD before: OpenVINOTargets-release.cmake).
ROOTS = ["openvino", "openvino_intel_cpu_plugin", "openvino_auto_plugin", "openvino_ir_frontend"]
HEADERS = ("h", "hpp", "hxx", "inc", "inl", "def", "ipp", "tpp", "embed")
# Flags of the CMake build that Bazel sets itself (optimization, debug information, warnings, the toolchain's).
DROPPED_FLAG_PREFIXES = ("-O", "-g", "-W", "-D", "-I", "-isystem", "--target", "--sysroot", "-nostdinc", "-fcolor",
                         "-fdiagnostics", "-ffile-prefix-map", "-fdebug-prefix-map", "-fmacro-prefix-map")


def rel(path, source, build):
    """A path of the source or build directory as a path in the repository (the build directory's under _build/; the
    callers name it per architecture)."""
    if path == source or path.startswith(source + "/"):
        return os.path.relpath(path, source)
    if path == build or path.startswith(build + "/"):
        return os.path.join("_build", os.path.relpath(path, build))
    return None


def copies(build):
    """The CPU plugin's copies of its kernels, one per instruction set (cross-compiled/<ISA>/<file>, build.ninja:
    cmake -E copy): copy -> original. Not the dispatchers (cross-compiled/<file>_disp.cpp), which CMake writes."""
    result = {}
    text = open(os.path.join(build, "build.ninja")).read()
    for m in re.finditer(r"^build ([^ |:]+/cross-compiled/[A-Z0-9_]+/[^ |:]+\.cpp)[^\n]*CUSTOM_COMMAND ([^ \n]+)", text, re.M):
        output, original = m.groups()
        result[os.path.join(build, output)] = original
    return result


def flags(group):
    out = []
    for f in " ".join(x["fragment"] for x in group.get("compileCommandFragments", [])).split():
        if f.startswith(DROPPED_FLAG_PREFIXES) or "/tmp/" in f or f.startswith("/"):
            continue
        out.append(f)
    return list(dict.fromkeys(out))


def fmt(items, indent=4):
    if not items:
        return "[]"
    pad = " " * (indent + 4)
    return "[\n" + "".join('%s"%s",\n' % (pad, i.replace("\\", "\\\\").replace('"', '\\"')) for i in items) + " " * indent + "]"


# The public interface of the libraries for NebulaStream, as the installed CMake configuration (OpenVINOTargets.cmake):
# the API's include directories, static linking without a threading library.
PUBLIC_INCLUDES = ["src/core/include", "src/inference/include", "src/frontends/common/include"]
PUBLIC_DEFINES = ["OPENVINO_STATIC_LIBRARY", "OV_THREAD=OV_THREAD_SEQ"]
# The architectures: the build directory of each (argument order) and its platform constraint.
ARCHITECTURES = [("x86_64", "//conditions:default"), ("aarch64", "@platforms//cpu:aarch64")]


def generate(source, build, arch):
    """The libraries of one configuration (names prefixed with the architecture), its generated files (repository
    path -> file), and the directories of its headers."""
    _, targets = cmake_file_api.load(build)
    ids = set()
    for r in ROOTS:
        if r in cmake_file_api.by_name(targets):
            ids |= cmake_file_api.closure(targets, r)
    kernel_copies = copies(build)
    generated, header_dirs, out = {}, set(), []
    gen_root = "_build_" + arch

    def path_in_repo(path):
        r = rel(path, source, build)
        return None if r is None else r.replace("_build/", gen_root + "/", 1) if r.startswith("_build/") else r

    def library_names(t):
        groups = t.get("compileGroups", [])
        return ["%s_%s" % (arch, t["name"]) if i == 0 else "%s_%s_%d" % (arch, t["name"], i) for i in range(len(groups))] or ["%s_%s" % (arch, t["name"])]

    for i in sorted(ids, key=lambda i: targets[i]["name"]):
        t = targets[i]
        if t["type"] not in ("STATIC_LIBRARY", "OBJECT_LIBRARY"):
            continue
        # The libraries of the dependencies (UTILITY targets generate files: in :<arch>_headers).
        dep_labels = sorted({":%s_%s" % (arch, targets[d["id"]]["name"]) for d in t.get("dependencies", [])
                             if d["id"] in ids and targets[d["id"]]["type"] in ("STATIC_LIBRARY", "OBJECT_LIBRARY")})
        groups = t.get("compileGroups", [])
        libs = library_names(t)
        for gi, group in enumerate(groups):
            srcs = []
            for si in group["sourceIndexes"]:
                path = t["sources"][si]["path"]
                path = path if os.path.isabs(path) else os.path.join(source, path)
                path = kernel_copies.get(path, path)
                r = path_in_repo(path)
                if r is None:
                    sys.exit("source outside the trees: " + path)
                if r.startswith(gen_root):
                    generated[r] = path
                srcs.append(r)
            includes = []
            for inc in group.get("includes", []):
                r = path_in_repo(inc["path"])
                if r is not None and r not in includes:
                    includes.append(r)
                    if not r.startswith(gen_root):
                        header_dirs.add(r)
            for s in srcs:
                if not s.startswith(gen_root):
                    header_dirs.add(os.path.dirname(s))
            # The dispatchers include their headers relative to the repository's root.
            if any(s.startswith(gen_root) for s in srcs):
                includes.append(".")
            copts = flags(group) + ['-I" + ROOT + "/%s' % d if not d.startswith(gen_root) else
                                    '-I$(GENDIR)/" + ROOT + "/%s' % d for d in includes]
            attrs = [
                '    name = "%s",' % libs[gi],
                "    srcs = %s," % fmt(sorted(srcs)),
                "    copts = %s," % fmt_expr(copts),
                # Bazel tokenizes defines like a shell: quotes in values need backslashes.
                "    local_defines = %s," % fmt(sorted({d["define"].replace('"', '\\"') for d in group.get("defines", [])})),
                "    deps = %s," % fmt(sorted(set(dep_labels + [":%s_headers" % arch] + ([":" + l for l in libs[1:]] if gi == 0 else [])))),
                "    linkstatic = True,",
            ]
            out.append("cc_library(\n%s\n)\n" % "\n".join(attrs))
        if not groups:
            out.append('cc_library(\n    name = "%s",\n    deps = %s,\n    linkstatic = True,\n)\n' % (libs[0], fmt(dep_labels)))

    # Generated headers in the build directory's include directories (the registries, oneDNN's configuration).
    for i in ids:
        for group in targets[i].get("compileGroups", []):
            for inc in group.get("includes", []):
                if inc["path"].startswith(build + "/"):
                    for dirpath, _, files in os.walk(inc["path"]):
                        for f in files:
                            if f.endswith(tuple("." + e for e in HEADERS)):
                                p = os.path.join(dirpath, f)
                                generated[path_in_repo(p)] = p
    roots = ["%s_%s" % (arch, r) for r in ROOTS if r in cmake_file_api.by_name(targets)]
    return out, generated, header_dirs, roots


def fmt_expr(items, indent=4):
    """A list of string expressions: items may close and reopen the string to splice in ROOT."""
    if not items:
        return "[]"
    pad = " " * (indent + 4)
    return "[\n" + "".join('%s"%s",\n' % (pad, i) for i in items) + " " * indent + "]"


def main():
    source = os.path.abspath(sys.argv[1])
    builds = [os.path.abspath(b) for b in sys.argv[2:]]
    if len(builds) != len(ARCHITECTURES):
        sys.exit("usage: openvino_build.py <source> <x86_64 build> <aarch64 build>")
    body, all_generated, selects = [], {}, {}
    for (arch, condition), build in zip(ARCHITECTURES, builds):
        out, generated, header_dirs, roots = generate(source, build, arch)
        # Header globs of the top directories only (their subdirectories are in them).
        tops = sorted(d for d in header_dirs if not any(d != o and d.startswith(o + "/") for o in header_dirs if o))
        globs = sorted("%s/**/*.%s" % (d, e) if d else "*.%s" % e for d in tops for e in HEADERS)
        gen_headers = sorted(r for r in generated if not r.endswith((".cpp", ".c")))
        body.append('cc_library(\n    name = "%s_headers",\n    textual_hdrs = glob(%s, allow_empty = True) + %s,\n)\n'
                    % (arch, fmt(globs), fmt(gen_headers)))
        body += out
        all_generated.update(generated)
        selects[condition] = roots
    shutil.rmtree(GENERATED, ignore_errors=True)
    for r, path in sorted(all_generated.items()):
        content = open(path).read().replace(source + "/", "")
        target = os.path.join(GENERATED, r[len("_build_"):])
        os.makedirs(os.path.dirname(target), exist_ok=True)
        open(target, "w").write(content)
    header = [open(os.path.join(ROOT, "CMakeLists.txt")).read().split("limitations under the License.")[0]
              + "limitations under the License.\n",
              "# Generated by bazel/tools/openvino_build.py from CMake configurations of OpenVINO (x86_64, aarch64); do not",
              "# edit. Every compile group of a CMake target is a cc_library, prefixed with the architecture.\n",
              'load("@rules_cc//cc:cc_library.bzl", "cc_library")\n',
              'package(default_visibility = ["//visibility:public"])\n',
              "# The repository's directory in the execution root, for the include directories (copts, not includes: those",
              "# would reach every dependent, also NebulaStream; OpenVINO has headers of the same name in different directories).",
              'ROOT = "external/" + repo_name()\n',
              "# The generated files of the CMake builds (third_party/openvino/generated/<architecture>/).",
              "[\n    genrule(\n        name = \"generated_\" + str(i),\n        srcs = [\"@@//third_party/openvino:generated/\" + f],\n"
              "        outs = [\"_build_\" + f],\n        cmd = \"cp $< $@\",\n    )\n    for i, f in enumerate(%s)\n]\n"
              % fmt(sorted(r[len("_build_"):] for r in all_generated), 4),
              "# What OpenVINO's installed CMake configuration gives its users (OpenVINOTargets.cmake).",
              'cc_library(\n    name = "openvino",\n    defines = %s,\n    includes = %s,\n    linkopts = ["-ldl", "-lpthread"],\n'
              "    deps = select({\n%s    }),\n)\n"
              % (fmt(PUBLIC_DEFINES), fmt(PUBLIC_INCLUDES),
                 "".join('        "%s": %s,\n' % (c, fmt(sorted(":" + r for r in roots), 8)) for c, roots in sorted(selects.items(), reverse=True))),
              ]
    open(os.path.join(ROOT, "third_party", "openvino", "BUILD.openvino.bazel"), "w").write("\n".join(header + body))
    print("libraries: %d, generated files: %d" % (sum(1 for x in body if x.startswith("cc_library")), len(all_generated)))


if __name__ == "__main__":
    main()
