# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The Cargo workspace as crate_universe reads it (crate.from_cargo in MODULE.bazel): a mirror of the workspace whose
member manifests name madsim's facade crates by their package names.

The coordinator crates declare madsim's facades under the names of the crates they stand in for, e.g.
`tokio = { package = "madsim-tokio", ... }`, while other members use the real tokio. crate_universe builds one table of
aliases for all members and rejects the two entries named tokio. In the mirror, those dependencies are named by their
packages (`madsim-tokio = { ... }`); the Rust targets of the coordinator get them under the names that their sources
use (MADSIM_ALIASES, bazel/madsim.bzl). The workspace's own files stay as they are.

The mirror is a directory tree with the rewritten manifests, the root manifest and Cargo.lock as files, and symbolic
links to the workspace for everything else (crate_universe reads the members' sources)."""

# Entries of the workspace that the mirror leaves out: Bazel's own, build directories, git, Bazel packages.
_SKIPPED_PREFIXES = ("bazel-", "cmake-build-", ".git")
_SKIPPED_NAMES = ("BUILD", "BUILD.bazel", "MODULE.bazel", "MODULE.bazel.lock", "REPO.bazel", "WORKSPACE")

def _rewrite(manifest):
    """The manifest with dependencies of the form `name = { ..., package = "madsim-..." ... }` named by their package."""
    lines = []
    for line in manifest.split("\n"):
        stripped = line.strip()
        if "=" in stripped and "package = \"madsim-" in stripped and stripped.find("{") > stripped.find("="):
            package = stripped.split("package = \"", 1)[1].split("\"", 1)[0]
            body = stripped.split("=", 1)[1].strip()
            body = body.replace(", package = \"%s\"" % package, "").replace("package = \"%s\", " % package, "")
            body = body.replace("package = \"%s\"" % package, "")
            line = "%s = %s" % (package, body)
        lines.append(line)
    return "\n".join(lines)

def _mirror(rctx, root, overrides):
    """Mirrors the directory root: files in overrides (path relative to root -> content) are written, directories that
    contain them are recreated, everything else is a symbolic link. (Starlark has no recursion: a work list.)"""
    pending = [(root, "")]
    for _ in range(10000):
        if not pending:
            break
        source, target = pending.pop()
        for entry in source.readdir():
            name = entry.basename
            if name.startswith(_SKIPPED_PREFIXES) or name in _SKIPPED_NAMES:
                continue
            relative = (target + "/" + name) if target else name
            if relative in overrides:
                continue
            if entry.is_dir and any([path.startswith(relative + "/") for path in overrides]):
                pending.append((entry, relative))
            else:
                rctx.symlink(entry, relative)

def _cargo_workspace_impl(rctx):
    root = rctx.path(rctx.attr.root).dirname
    overrides = {
        "Cargo.toml": rctx.read(rctx.attr.root),
        "Cargo.lock": rctx.read(rctx.attr.lockfile),
    }
    for manifest in rctx.attr.manifests:
        path = rctx.path(manifest)
        relative = str(path)[len(str(root)) + 1:]
        overrides[relative] = _rewrite(rctx.read(manifest))
    _mirror(rctx, root, overrides)
    for relative, content in overrides.items():
        rctx.file(relative, content, executable = False)
    rctx.file("BUILD.bazel", "exports_files(glob([\"**/Cargo.toml\", \"Cargo.lock\"]))\n")

cargo_workspace = repository_rule(
    implementation = _cargo_workspace_impl,
    doc = "The Cargo workspace with madsim's facades named by their packages, for crate_universe (see the file).",
    attrs = {
        "lockfile": attr.label(mandatory = True, allow_single_file = True),
        # The members' manifests (the root manifest is root).
        "manifests": attr.label_list(mandatory = True, allow_files = True),
        # The workspace's root manifest.
        "root": attr.label(mandatory = True, allow_single_file = True),
    },
)
