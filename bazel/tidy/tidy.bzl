# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""clang-tidy per C++ source file, as an aspect (--config=tidy): bazel/tools/tidy.py runs it and reports.

For every source file of a NebulaStream target (package nes-*, no generated sources), an action runs clang-tidy with the
compile flags that Bazel uses for the file and .clang-tidy, and writes all findings (-export-fixes) and the output. It
never fails on findings: its result stays reusable, cached under the hash of the file, its headers, the flags and the
configuration. tidy.py decides what counts (every finding, or those in changed lines) and what fails (WarningsAsErrors).
"""

load("@rules_cc//cc:action_names.bzl", "ACTION_NAMES")
load("@rules_cc//cc:find_cc_toolchain.bzl", "find_cc_toolchain", "use_cc_toolchain")
load("@rules_cc//cc/common:cc_common.bzl", "cc_common")
load("@rules_cc//cc/common:cc_info.bzl", "CcInfo")

# The warnings of NebulaStream's code: .bazelrc gives them to //nes-* with --per_file_copt, which an aspect cannot read.
# clang-tidy reports them as clang-diagnostic-* (.clang-tidy enables all checks); the CI's compilation database has them.
NES_WARNINGS = [
    "-Wall",
    "-Wconstant-conversion",
    "-Wbitwise-instead-of-logical",
    "-Wextra",
    "-pedantic",
    "-Wno-null-character",
    "-Wno-dollar-in-identifier-extension",
    "-Werror=extra",
    "-Werror=exceptions",
    "-Werror=all",
    "-Werror=integer-overflow",
    "-Werror=return-type",
    "-Werror=return-stack-address",
    "-Werror=delete-non-virtual-dtor",
    "-Werror=deprecated",
    "-Werror=writable-strings",
    "-Werror=array-bounds",
    "-Werror=ignored-qualifiers",
    "-Werror=sign-compare",
    "-Wno-deprecated-copy-with-dtor",
    "-Wno-unused-variable",
    "-Wno-unused-but-set-variable",
    "-Wno-deprecated-declarations",
    "-Wno-invalid-offsetof",
    "-Wno-nullability-extension",
    "-Wno-c2y-extensions",
]

_SOURCE_EXTENSIONS = ["c", "cc", "cpp", "cxx"]

def _compilation_context(ctx, target):
    """The target's compilation context with the private headers of implementation_deps, which CcInfo leaves out."""
    return cc_common.merge_compilation_contexts(compilation_contexts = [target[CcInfo].compilation_context] + [
        dep[CcInfo].compilation_context
        for attribute in ["deps", "implementation_deps"]
        for dep in getattr(ctx.rule.attr, attribute, [])
        if CcInfo in dep
    ])

def _flags(ctx, source, compilation_context, cc_toolchain, feature_configuration):
    # Without -fpass-plugin (the Nautilus inlining pass): it changes the generated code only, and its label is not in data.
    rule_copts = [
        ctx.expand_make_variables("copts", ctx.expand_location(copt, getattr(ctx.rule.attr, "data", [])), {})
        for copt in getattr(ctx.rule.attr, "copts", [])
        if not copt.startswith("-fpass-plugin=")
    ]
    is_c = source.extension == "c"
    user_flags = ctx.fragments.cpp.copts + (ctx.fragments.cpp.conlyopts if is_c else ctx.fragments.cpp.cxxopts) + NES_WARNINGS + rule_copts
    variables = cc_common.create_compile_variables(
        feature_configuration = feature_configuration,
        cc_toolchain = cc_toolchain,
        user_compile_flags = user_flags,
        source_file = source.path,
        include_directories = compilation_context.includes,
        quote_include_directories = compilation_context.quote_includes,
        # The include paths of external repositories (feature external_include_paths) are system includes too.
        system_include_directories = depset(transitive = [compilation_context.system_includes, compilation_context.external_includes]),
        framework_include_directories = compilation_context.framework_includes,
        # The target's own local_defines are not in its CcInfo; Bazel tokenizes them as a shell would (\" -> ").
        preprocessor_defines = depset(
            [
                token
                for define in getattr(ctx.rule.attr, "local_defines", [])
                for token in ctx.tokenize(
                    ctx.expand_make_variables("local_defines", ctx.expand_location(define, getattr(ctx.rule.attr, "data", [])), {}),
                )
            ],
            transitive = [compilation_context.defines, compilation_context.local_defines],
        ),
    )
    return cc_common.get_memory_inefficient_command_line(
        feature_configuration = feature_configuration,
        action_name = ACTION_NAMES.c_compile if is_c else ACTION_NAMES.cpp_compile,
        variables = variables,
    )

def _clang_tidy_impl(target, ctx):
    if CcInfo not in target or not ctx.label.package.startswith("nes-") or ctx.label.workspace_name:
        return []
    sources = [
        f
        for src in getattr(ctx.rule.attr, "srcs", [])
        for f in src.files.to_list()
        if f.is_source and f.extension in _SOURCE_EXTENSIONS
    ]
    if not sources:
        return []
    cc_toolchain = find_cc_toolchain(ctx)
    feature_configuration = cc_common.configure_features(
        ctx = ctx,
        cc_toolchain = cc_toolchain,
        requested_features = ctx.features,
        unsupported_features = ctx.disabled_features,
    )
    compilation_context = _compilation_context(ctx, target)
    outputs = []
    for source in sources:
        prefix = "%s.tidy/%s" % (ctx.label.name, source.short_path)
        fixes = ctx.actions.declare_file(prefix + ".yaml")
        log = ctx.actions.declare_file(prefix + ".log")
        args = ctx.actions.args()
        args.add_all([ctx.executable._clang_tidy, ctx.file._config, source, fixes, log])
        args.add_all(_flags(ctx, source, compilation_context, cc_toolchain, feature_configuration))
        ctx.actions.run(
            executable = ctx.executable._run,
            arguments = [args],
            inputs = depset(
                [source, ctx.file._config],
                transitive = [compilation_context.headers, cc_toolchain.all_files],
            ),
            # clang-tidy finds clang's builtin headers next to its real path (@llvm_tools).
            tools = [ctx.executable._clang_tidy] + ctx.files._builtin_headers,
            outputs = [fixes, log],
            mnemonic = "ClangTidy",
            progress_message = "clang-tidy %{label}: " + source.short_path,
        )
        outputs += [fixes, log]
    return [OutputGroupInfo(clang_tidy = depset(outputs))]

clang_tidy = aspect(
    implementation = _clang_tidy_impl,
    doc = "clang-tidy per C++ source file of a NebulaStream target (see the file's documentation).",
    attrs = {
        "_builtin_headers": attr.label(default = "//bazel:clang_builtin_headers", cfg = "exec"),
        "_clang_tidy": attr.label(default = "//bazel:clang-tidy", executable = True, cfg = "exec", allow_single_file = True),
        "_config": attr.label(default = "//:.clang-tidy", allow_single_file = True),
        "_run": attr.label(default = "//bazel/tidy:run_clang_tidy", executable = True, cfg = "exec"),
    },
    fragments = ["cpp"],
    toolchains = use_cc_toolchain(),
)
