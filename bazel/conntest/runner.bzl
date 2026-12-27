# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The files of the runner image's Python (bazel/conntest/BUILD.bazel): the interpreter of the Python toolchain under
<python>, and the packages under <venv>/lib/python3.X/site-packages, for a venv whose pyvenv.cfg and bin/ the BUILD
file adds. As rules_pkg's PackageFilesInfo, for pkg_tar."""

load("@rules_pkg//pkg:providers.bzl", "PackageFilesInfo")

def _site_packages_path(file):
    """The path of a package's file under site-packages, or None (the files of a pip repository are in its
    site-packages directory)."""
    _, separator, path = file.short_path.partition("/site-packages/")
    return path if separator else None

def _runtime_path(file):
    """The path of a file of the Python toolchain's repository, without the repository."""
    return file.short_path.split("/", 2)[2] if file.short_path.startswith("../") else file.short_path

def _venv_files_impl(ctx):
    runtime = ctx.toolchains["@rules_python//python:toolchain_type"].py3_runtime
    version = "python%s.%s" % (runtime.interpreter_version_info.major, runtime.interpreter_version_info.minor)
    files = {}
    for file in runtime.files.to_list() + [runtime.interpreter]:
        files["%s/%s" % (ctx.attr.python, _runtime_path(file))] = file
    for package in ctx.attr.packages:
        for file in package[DefaultInfo].default_runfiles.files.to_list():
            path = _site_packages_path(file)
            if path and "/__pycache__/" not in path:
                files["%s/lib/%s/site-packages/%s" % (ctx.attr.venv, version, path)] = file
    return [
        DefaultInfo(files = depset(files.values())),
        PackageFilesInfo(dest_src_map = files, attributes = {"mode": "0755"}),
    ]

venv_files = rule(
    implementation = _venv_files_impl,
    doc = "The interpreter of the Python toolchain and the packages (with their dist-info) of a venv, for pkg_tar.",
    attrs = {
        "packages": attr.label_list(doc = "py_library targets of pip repositories, with their dependencies"),
        "python": attr.string(mandatory = True, doc = "the directory of the interpreter in the image"),
        "venv": attr.string(mandatory = True, doc = "the directory of the venv in the image"),
    },
    toolchains = ["@rules_python//python:toolchain_type"],
)
