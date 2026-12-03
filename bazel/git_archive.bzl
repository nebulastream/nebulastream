# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""A source archive with its git submodules: GitHub's archives of a tag or commit leave the submodule directories empty.
Each submodule is an archive of its pinned commit, extracted into its directory; patches then apply to the whole tree."""

def _archive_with_submodules_impl(rctx):
    rctx.download_and_extract(url = rctx.attr.url, sha256 = rctx.attr.sha256, stripPrefix = rctx.attr.strip_prefix)
    for path, archive in rctx.attr.submodules.items():
        url, sha256, strip_prefix = archive
        rctx.delete(path)
        rctx.download_and_extract(url = url, sha256 = sha256, stripPrefix = strip_prefix, output = path)
    for patch, directory in rctx.attr.patches.items():
        result = rctx.execute(["patch", "-p1", "--forward", "--batch", "-d", directory, "-i", str(rctx.path(patch))])
        if result.return_code != 0:
            fail("cannot apply {} in {}:\n{}{}".format(patch, directory, result.stdout, result.stderr))
    rctx.file("BUILD.bazel", rctx.read(rctx.attr.build_file))

archive_with_submodules = repository_rule(
    implementation = _archive_with_submodules_impl,
    doc = "A source archive with its submodules (see the file's documentation).",
    attrs = {
        "build_file": attr.label(mandatory = True, allow_single_file = True),
        # The patches (-p1) and the directory in which each applies ("." for the root).
        "patches": attr.label_keyed_string_dict(),
        "sha256": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
        # Directory -> [URL, sha256, strip prefix] of the submodule's archive.
        "submodules": attr.string_list_dict(),
        "url": attr.string(mandatory = True),
    },
)
