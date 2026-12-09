# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The sanitizer variants of the tests, as the CI runs every test under each sanitizer (USE_SANITIZER, .github/.env).

sanitizer_variants(), at the end of a BUILD file, adds <test>-asan, <test>-tsan and <test>-ubsan for every test of the
package that is not manual and not tagged no-sanitizers (the large systests, which the CI runs without sanitizer). A variant builds the test and its data with the sanitizer (a transition: compiler and
linker flags, and //bazel:sanitizer for the Rust toolchains with a sanitized standard library and the TSan
suppressions), with the CI's environment of that sanitizer. The configuration of the build stays the same: a variant
is a target, part of //... as the CI runs every test under each sanitizer, and a test suite per sanitizer collects them:
<package>:<sanitizer> for a package, //bazel/sanitizers:<sanitizer> for all (TEST_PACKAGES):

    bazel test --config=remote //bazel/sanitizers:asan
    bazel test --config=remote //nes-common:tsan
    bazel test --config=remote //nes-common:VersionTest-ubsan
"""

load(":tests.bzl", "test_policy")

_SANITIZER = str(Label("//bazel:sanitizer"))
_COPT = "//command_line_option:copt"
_PER_FILE_COPT = "//command_line_option:per_file_copt"
_LINKOPT = "//command_line_option:linkopt"

# Per variant: the value of //bazel:sanitizer, the flags of compiling and linking (as CMake's USE_SANITIZER), the
# exceptions for dependencies (per_file_copt, as vcpkg's per-port overrides vcpkg/custom-triplets/bits/ports), and the
# environment of the tests (.github/.env/test-<sanitizer>.env; TSan's suppressions are in every binary, //bazel:BUILD),
# and the tags of tests without this variant.
SANITIZERS = {
    "asan": struct(
        setting = "address",
        copts = ["-fsanitize=address"],
        linkopts = ["-fsanitize=address"],
        per_file_copts = [],
        env = {"ASAN_OPTIONS": "detect_leaks=0"},
        skip_tags = [],
    ),
    "tsan": struct(
        setting = "thread",
        # Stack traces are prohibitively slow under TSan (CMakeLists.txt).
        copts = ["-fsanitize=thread", "-UNES_LOG_WITH_STACKTRACE"],
        linkopts = ["-fsanitize=thread"],
        per_file_copts = [],
        # The coordinator's property tests with fewer cases.
        env = {"PROPTEST_CASES": "32"},
        # The CI runs TSan on the unit tests and systests, not on the Docker tests (.github/ci/matrix.yaml).
        skip_tags = ["docker"],
    ),
    "ubsan": struct(
        setting = "undefined",
        copts = ["-fsanitize=undefined", "-fno-sanitize=alignment"],
        linkopts = ["-fsanitize=undefined", "-fno-sanitize=alignment"],
        per_file_copts = [
            # OpenVINO without the function check: its CPU plugin calls JIT code through function pointers, and
            # -fsanitize=function reads a signature before the target, outside the JIT code's page (a SEGV). The CI
            # builds OpenVINO without UBSan at all (openvino-ubsan.cmake).
            "external/.archive_with_submodules.openvino/.*@-fno-sanitize=function",
            # LLVM as with LLVM_USE_SANITIZER=Undefined (llvm-ubsan.cmake): without the vptr and function checks.
            "external/.llvm_configure.llvm-project/.*@-fno-sanitize=vptr,-fno-sanitize=function",
        ],
        env = {},
        skip_tags = [],
    ),
}

# The packages with tests, which call sanitizer_variants(): //bazel/sanitizers collects their suites.
TEST_PACKAGES = [
    "//",
    "//nes-common",
    "//nes-configurations/tests",
    "//nes-configurations/tests/UnitTests/Configurations",
    "//nes-coordinator/bridge/tests",
    "//nes-coordinator/controller",
    "//nes-coordinator/migration",
    "//nes-coordinator/model",
    "//nes-coordinator/request-handler",
    "//nes-data-types/tests/UnitTests",
    "//nes-executable/tests",
    "//nes-frontend/nebucli",
    "//nes-frontend/repl",
    "//nes-inference/tests",
    "//nes-input-formatters/tests/UnitTests",
    "//nes-logical-operators/tests",
    "//nes-memory/tests",
    "//nes-nautilus/tests",
    "//nes-physical-operators/rust/cast-to-unix-timestamp",
    "//nes-physical-operators/tests",
    "//nes-plugins/Functions/Conditional",
    "//nes-plugins/Rules/RedundantUnionRemovalRule",
    "//nes-plugins/Sinks/KafkaSink",
    "//nes-plugins/Sinks/MQTTSink",
    "//nes-plugins/Sinks/TCPSink",
    "//nes-plugins/Sinks/TCPSink/tests",
    "//nes-plugins/Sources/GeneratorSource/tests",
    "//nes-plugins/Sources/MQTTSource",
    "//nes-plugins/Sources/MQTTSource/tests",
    "//nes-plugins/Sources/TCPSource",
    "//nes-plugins/Sources/TCPSource/tests",
    "//nes-query-compiler/tests",
    "//nes-query-engine/tests",
    "//nes-query-optimizer/tests",
    "//nes-query-optimizer/tests/Rules",
    "//nes-query-optimizer/tests/Rules/Static",
    "//nes-runtime/tests/UnitTests/Runtime",
    "//nes-single-node-worker",
    "//nes-sinks/tests",
    "//nes-sources/tests",
    "//nes-sql-parser/tests",
    "//nes-systests",
    "//nes-systests/systest/checksum",
    "//nes-systests/systest/tests",
]

# The tag of every variant and the kinds of tests that get variants: not py_test, which runs no native code.
VARIANT_TAG = "sanitizer"

# The tag of tests without variants.
NO_VARIANTS_TAG = "no-sanitizers"
_KINDS = ["cc_test", "native_test", "rust_test", "sh_test"]

def _sanitizer_transition_impl(settings, attr):
    sanitizer = SANITIZERS[attr.sanitizer]
    return {
        _COPT: settings[_COPT] + sanitizer.copts,
        _LINKOPT: settings[_LINKOPT] + sanitizer.linkopts,
        _PER_FILE_COPT: settings[_PER_FILE_COPT] + sanitizer.per_file_copts,
        _SANITIZER: sanitizer.setting,
    }

_sanitizer_transition = transition(
    implementation = _sanitizer_transition_impl,
    inputs = [_COPT, _LINKOPT, _PER_FILE_COPT],
    outputs = [_COPT, _LINKOPT, _PER_FILE_COPT, _SANITIZER],
)

def _rlocation(file):
    """The path of a file in the runfiles tree."""
    return file.short_path[3:] if file.short_path.startswith("../") else "_main/" + file.short_path

def _sanitized_test_impl(ctx):
    test = ctx.attr.test[0]
    test_executable = test[DefaultInfo].files_to_run.executable
    symbolizer = ctx.file._symbolizer

    # A launcher: llvm-symbolizer on the PATH, where the sanitizer runtimes look for it. Without it, the reports have
    # addresses only, and the suppressions (by function name) do not match.
    executable = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.write(
        output = executable,
        content = """#!/bin/sh
runfiles="${{TEST_SRCDIR:-$0.runfiles}}"
PATH="$runfiles/{symbolizer}:$PATH" exec "$runfiles/{test}" "$@"
""".format(symbolizer = _rlocation(symbolizer).rpartition("/")[0], test = _rlocation(test_executable)),
        is_executable = True,
    )
    runfiles = ctx.runfiles(files = [executable, test_executable, symbolizer]).merge(test[DefaultInfo].default_runfiles)
    for target in ctx.attr.data:
        runfiles = runfiles.merge(ctx.runfiles(transitive_files = target[DefaultInfo].files))
        runfiles = runfiles.merge(target[DefaultInfo].default_runfiles)
    environment = {key: ctx.expand_location(value, ctx.attr.data) for key, value in ctx.attr.env.items()}
    return [
        DefaultInfo(executable = executable, runfiles = runfiles),
        RunEnvironmentInfo(environment = environment, inherited_environment = ctx.attr.env_inherit),
    ]

nes_sanitized_test = rule(
    implementation = _sanitized_test_impl,
    doc = "A test built with a sanitizer (see the file's documentation). args and env refer to data, as in the test.",
    attrs = {
        # The test's data, with the sanitizer too: args and env expand their locations against it.
        "data": attr.label_list(allow_files = True, cfg = _sanitizer_transition),
        "env": attr.string_dict(),
        "env_inherit": attr.string_list(),
        "sanitizer": attr.string(mandatory = True, values = SANITIZERS.keys()),
        "test": attr.label(mandatory = True, executable = True, cfg = _sanitizer_transition),
        "_allowlist_function_transition": attr.label(default = "@bazel_tools//tools/allowlists/function_transition_allowlist"),
        "_symbolizer": attr.label(default = "@llvm_distribution//:bin/llvm-symbolizer", allow_single_file = True, cfg = "exec"),
    },
    test = True,
)

# The attributes of a test that a variant keeps; the timeout at least long (900 s): the sanitizers slow the tests down
# (the CI gives every test 1200 s).
_KEPT = ["args", "env_inherit", "exec_properties", "flaky", "local", "shard_count", "size", "target_compatible_with"]
_LONGER = {"eternal": "eternal", "long": "long"}

def sanitizer_variants():
    """Adds the sanitizer variants of the package's tests and a suite per sanitizer (call it at the end of the BUILD
    file, and list the package in TEST_PACKAGES)."""
    variants = {sanitizer: [] for sanitizer in SANITIZERS}
    for name, test in native.existing_rules().items():
        if test["kind"] not in _KINDS or "manual" in test.get("tags", []) or NO_VARIANTS_TAG in test.get("tags", []):
            continue

        # The files that args and env refer to: the test's data and, for shell tests, its script.
        data = list(test.get("data", []))
        if test["kind"] == "sh_test":
            data += [s for s in test.get("srcs", []) if s not in data]
        for sanitizer, settings in SANITIZERS.items():
            if [t for t in settings.skip_tags if t in test.get("tags", [])]:
                continue
            env = dict(test.get("env", {}))
            env.update(settings.env)
            variant = "%s-%s" % (name, sanitizer)
            attributes = {attribute: test[attribute] for attribute in _KEPT if test.get(attribute) not in (None, False, -1, "", [], {})}
            attributes["tags"] = [t for t in test.get("tags", [])] + [VARIANT_TAG, sanitizer]
            attributes["timeout"] = _LONGER.get(test.get("timeout"), "long")

            # The lists of bazel/test_list.bzl by the variant's own label.
            nes_sanitized_test(
                name = variant,
                test = ":" + name,
                sanitizer = sanitizer,
                data = data,
                env = env,
                **test_policy(variant, attributes)
            )
            # Not a skipped variant: a suite runs its tests, manual or not.
            if "skipped" not in test_policy(variant, {})["tags"]:
                variants[sanitizer].append(":" + variant)
    for sanitizer, tests in variants.items():
        # Not without tests: an empty test_suite holds every test of the package.
        if tests:
            native.test_suite(name = sanitizer, tests = tests, tags = ["manual"])

def sanitizer_suites():
    """The suites of all packages, per sanitizer (//bazel/sanitizers)."""
    for sanitizer in SANITIZERS:
        native.test_suite(
            name = sanitizer,
            tests = ["%s:%s" % (package, sanitizer) for package in TEST_PACKAGES],
            tags = ["manual"],
        )
