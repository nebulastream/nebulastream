# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The CPU of the machine that runs Bazel, as explicit compiler flags (the benchmark build's -march=native).

A remote worker would resolve -march=native to its own CPU, and a cache would hand out objects for one CPU to a machine
with another: the flag is the same text on every machine. This repository rule runs on the client and asks the
toolchain's clang what -march=native (-mcpu=native on aarch64) means there: the CPU and its features (a virtual machine
can hide some). native_flags.inc holds them as a clang response file; it predefines the same macros as -march=native.
As CMake's NES_BUILD_NATIVE, the benchmark build passes it only to NebulaStream's own C++ files (--per_file_copt,
.bazelrc); //bazel:defines makes it an input of their compile actions, so their cache keys contain this CPU.
"""

def _cc1_line(rctx, clang, flag):
    result = rctx.execute([clang, flag, "-###", "-x", "c", "-c", "/dev/null", "-o", "/dev/null"])
    if result.return_code != 0:
        fail("%s %s -### failed: %s" % (clang, flag, result.stderr))
    for line in result.stderr.splitlines():
        if '"-cc1"' in line:
            return [t.strip('"') for t in line.strip().split(" ")]
    fail("no -cc1 line in the output of %s %s -###" % (clang, flag))

def _option(tokens, name):
    """The values of a cc1 option (it can repeat): -target-cpu x -target-feature +a ..."""
    return [tokens[i + 1] for i in range(len(tokens) - 1) if tokens[i] == name]

def _run(rctx, args):
    return rctx.execute(args + ["-x", "c", "-c", "/dev/null", "-o", "/dev/null"])

def _macros(rctx, clang, flags):
    result = rctx.execute([clang] + flags + ["-x", "c", "-dM", "-E", "/dev/null"])
    if result.return_code != 0:
        fail("%s %s -dM -E failed: %s" % (clang, " ".join(flags), result.stderr))
    return sorted(result.stdout.splitlines())

def _native_cpu_impl(rctx):
    aarch64 = rctx.os.arch in ("aarch64", "arm64")
    clang = str(rctx.path(Label(rctx.attr.clang_aarch64 if aarch64 else rctx.attr.clang_x86_64)))
    cpu_flag = "-mcpu" if aarch64 else "-march"

    native = _cc1_line(rctx, clang, cpu_flag + "=native")
    cpus = _option(native, "-target-cpu")
    if not cpus:
        fail("clang names no CPU for %s=native" % cpu_flag)
    cpu = cpus[-1]
    flags = ["%s=%s" % (cpu_flag, cpu), "-mtune=" + cpu]

    # The features as driver flags (-mavx2, -mno-avx512f), not as cc1 flags: a target's own -m flags come later on the
    # command line and win, as they do over -march=native. A feature without a driver flag (64bit, cx8, ...) follows
    # from the CPU; the check of the predefined macros below finds one that does not.
    if not aarch64:
        features = []
        for f in _option(native, "-target-feature"):
            features.append(("-m" if f[0] == "+" else "-mno-") + f[1:])
        for _ in range(10):
            result = _run(rctx, [clang] + flags + features)
            if result.return_code == 0:
                break
            unknown = [line.split("'")[1] for line in result.stderr.splitlines() if "unknown argument" in line and "'" in line]
            if not unknown:
                fail("%s %s failed: %s" % (clang, " ".join(flags + features), result.stderr))
            features = [f for f in features if f not in unknown]
        flags += features

    native_macros = _macros(rctx, clang, [cpu_flag + "=native", "-mtune=native"])
    macros = _macros(rctx, clang, flags)
    if native_macros != macros:
        fail("the flags for %s=native predefine other macros than %s=native itself:\n%s\nonly native: %s\nonly flags: %s" % (
            cpu_flag,
            cpu_flag,
            " ".join(flags),
            [m for m in native_macros if m not in macros],
            [m for m in macros if m not in native_macros],
        ))

    rctx.file("native_flags.inc", "\n".join(flags) + "\n")
    rctx.file("BUILD.bazel", 'exports_files(["native_flags.inc"])\n')

native_cpu = repository_rule(
    implementation = _native_cpu_impl,
    attrs = {
        # Strings, not labels: only the clang of this machine's architecture is fetched.
        "clang_x86_64": attr.string(default = "@llvm_distribution//:bin/clang"),
        "clang_aarch64": attr.string(default = "@llvm_distribution_aarch64//:bin/clang"),
    },
    local = True,
)
