#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""compile_commands.json for clangd (VS Code, other editors) from the compile actions of the Bazel build:

    bazel run //:compile_commands                                  # every target, --config=debug
    bazel run //:compile_commands -- //nes-sql-parser/...          # the sources of these targets
    bazel run //:compile_commands -- -- --config=remote --config=debug   # flags after the second --: instead of debug

The commands are those of `bazel aquery`, so they carry the flags that .bazelrc gives with --per_file_copt and that a
rule cannot see. Each NebulaStream source file gets the command of its first compile action. The paths are relative to
Bazel's execution root, which is the "directory" of every entry. The script first builds the generated headers of the
targets (output group compilation_prerequisites_INTERNAL_), so that clangd finds them in the execution root.
"""
import argparse
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

# The internal bazel runs without progress and information, as tidy.py's.
QUIET = ["--noshow_progress", "--ui_event_filters=-info,-progress,-debug,-warning"]
DEFAULT_FLAGS = ["--config=debug"]


def bazel(command, *args, capture=True):
    """A quiet bazel command. BAZEL_STARTUP: startup options, as for tidy.py."""
    startup = shlex.split(os.environ.get("BAZEL_STARTUP", ""))
    return subprocess.run([os.environ.get("BAZEL", "bazel"), *startup, command, *QUIET, *args], text=True,
                          stdout=subprocess.PIPE if capture else None, check=True)


def entry(action, execution_root):
    """The database entry of a CppCompile action; None for a header check, a generated or an external source."""
    arguments = list(action["arguments"])
    # Without the header checks of parse_headers (-fsyntax-only, no -c): clangd takes a header's flags from a source
    # that includes it.
    if "-c" not in arguments:
        return None
    source = arguments[arguments.index("-c") + 1]
    if source.startswith(("external/", "bazel-out/")):
        return None
    # Without -fpass-plugin (the Nautilus inlining pass): the plugin changes the generated code only, and it is a build
    # output that --remote_download_toplevel does not download, so clangd would fail to load it.
    arguments = [argument for argument in arguments if not argument.startswith("-fpass-plugin=")]
    return {"directory": execution_root, "file": source, "arguments": arguments}


def main():
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("targets", nargs="*", default=["//..."], help="target patterns (default: //...)")
    parser.add_argument("--output", type=Path, help="the database (default: compile_commands.json in the checkout)")
    args = parser.parse_args(argv[:split])
    flags = argv[split + 1:] or DEFAULT_FLAGS
    root = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", "."))
    os.chdir(root)

    print("Building the generated headers ...", file=sys.stderr)
    bazel("build", "--keep_going", "--output_groups=compilation_prerequisites_INTERNAL_", *flags, "--", *args.targets,
          capture=False)
    execution_root = bazel("info", "execution_root", *flags).stdout.strip()
    query = 'mnemonic("CppCompile", deps(%s))' % " + ".join(args.targets)
    graph = json.loads(bazel("aquery", "--output=jsonproto", "--include_artifacts=false", *flags, query).stdout)

    database = {}
    for action in graph.get("actions", []):
        compile_command = entry(action, execution_root)
        if compile_command:
            database.setdefault(compile_command["file"], compile_command)
    output = args.output or root / "compile_commands.json"
    output.write_text(json.dumps(sorted(database.values(), key=lambda e: e["file"]), indent=1) + "\n")
    print(f"{output}: {len(database)} source files", file=sys.stderr)
    # clangd of the toolchain's version (//bazel:clangd), e.g. for VS Code's setting clangd.path.
    clangd = bazel("cquery", "--output=files", *flags, "//bazel:clangd").stdout.strip()
    print(f"clangd: {Path(execution_root) / clangd}", file=sys.stderr)


if __name__ == "__main__":
    main()
