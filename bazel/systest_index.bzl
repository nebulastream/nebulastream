# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The groups of every systest file (its "# groups: [...]" line) and the large data files that it attaches
("ATTACH FILE large/..."), for the test targets of nes-systests/BUILD.bazel.

A BUILD file cannot read files, a repository rule can: this one reads the test files of the main repository and
writes groups.bzl. Bazel runs it again when a file in nes-systests changes."""

def _systest_index_impl(rctx):
    root = rctx.workspace_root.get_child("nes-systests")
    rctx.watch_tree(root)
    groups = {}
    # The files of testdata/large that a test file attaches (bazel/systest_large_data.bzl).
    large = {}
    pending = [root]
    for _ in range(100000):
        if not pending:
            break
        directory = pending.pop()
        for entry in directory.readdir():
            if entry.is_dir:
                if entry.basename not in ["systest", "testdata"]:
                    pending.append(entry)
            elif entry.basename.endswith(".test"):
                relative = str(entry)[len(str(root)) + 1:]
                groups[relative] = []
                for line in rctx.read(entry, watch = "no").splitlines():
                    if line.startswith("# groups:"):
                        names = line[len("# groups:"):].strip().lstrip("[").rstrip("]")
                        groups[relative] = [name.strip() for name in names.split(",") if name.strip()]
                    elif line.startswith("ATTACH FILE large/"):
                        large.setdefault(relative, []).append(line[len("ATTACH FILE "):].split(" ")[0].strip())
    rctx.file("groups.bzl", "SYSTEST_GROUPS = " + json.encode_indent(groups, indent = "    ") + "\n" +
                            "SYSTEST_LARGE_FILES = " + json.encode_indent(large, indent = "    ") + "\n")
    rctx.file("BUILD.bazel", "")

systest_index = repository_rule(
    implementation = _systest_index_impl,
    doc = "The groups of the systest files in nes-systests (see the file's documentation).",
    local = True,
)
