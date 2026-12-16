# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fills BuildInfo.hpp.in with the build settings; the commit and time are filled when stamped."""

load("@bazel_skylib//rules:common_settings.bzl", "BuildSettingInfo")

def _inlining(ctx):
    # As bazel/nautilus_inlining.bzl applies the pass (on with a sanitizer fails there).
    inlining = ctx.attr.nautilus_inlining[BuildSettingInfo].value
    sanitizer = ctx.attr.sanitizer[BuildSettingInfo].value
    return "enabled" if inlining != "off" and sanitizer == "none" else "disabled"

def _build_info_template_impl(ctx):
    out = ctx.actions.declare_file(ctx.label.name + ".hpp.in")
    ctx.actions.expand_template(
        template = ctx.file.template,
        output = out,
        substitutions = {
            "@NES_BUILD_VERSION@": "TBA",
            "@NES_BUILD_TYPE@": ctx.attr.build_type[BuildSettingInfo].value,
            "@NES_BUILD_SANITIZER@": ctx.attr.sanitizer[BuildSettingInfo].value,
            "@NES_BUILD_NAUTILUS_INLINING@": _inlining(ctx),
            "@NES_BUILD_COMPILER@": ctx.attr.compiler,
            "@NES_BUILD_COMPILER_FLAGS@": " ".join(ctx.fragments.cpp.copts + ctx.fragments.cpp.cxxopts),
            "@NES_BUILD_STDLIB@": "libstdc++",
            "@NES_BUILD_LOG_LEVEL@": ctx.attr.log_level[BuildSettingInfo].value,
            "@NES_BUILD_VCPKG_BASELINE@": "none (Bazel)",
        },
    )
    return [DefaultInfo(files = depset([out]))]

build_info_template = rule(
    implementation = _build_info_template_impl,
    attrs = {
        "template": attr.label(allow_single_file = True),
        "compiler": attr.string(doc = "As CMake names it, e.g. Clang 22.1.2."),
        "build_type": attr.label(),
        "log_level": attr.label(),
        "sanitizer": attr.label(),
        "nautilus_inlining": attr.label(),
    },
    fragments = ["cpp"],
)
