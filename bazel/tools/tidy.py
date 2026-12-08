#!/usr/bin/env -S uv run --quiet --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml"]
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

"""clang-tidy with Bazel, in the modes of the CMake targets (cmake/ClangTidy.cmake, scripts/tidy.sh):

    bazel run //:tidy                         # full: every C++ source file of NebulaStream (tidy-full)
    bazel run //:tidy -- --diff               # the uncommitted changes, findings in changed lines only (tidy-diff)
    bazel run //:tidy -- --diff origin/main   # the branch (tidy-diff-to-main)
    bazel run //:tidy -- --diff --fix         # and apply the fixes (tidy-diff-fix)
    bazel run //:tidy -- --diff -- --config=remote    # flags after the second -- go to bazel build

The aspect of bazel/tidy/tidy.bzl (--config=tidy) runs clang-tidy per source file and keeps every finding, cached; this
script builds it for the targets in question and decides what counts: in full mode every finding (a header's once), in
diff mode those in the lines of `git diff -U0 <base>` (without *.inc and vcpkg/, as tidy.sh), as clang-tidy-diff.py.
Findings of a check in .clang-tidy's WarningsAsErrors are errors and set the exit status to 1. --report writes the
output without colors, --export-fixes the fixes (as NES_TIDY_EXPORT_FIXES); --fix applies them with the toolchain's
clang-apply-replacements.
"""
import argparse
import fnmatch
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

RED, YELLOW, BOLD, RESET = "\033[1;31m", "\033[1;33m", "\033[1m", "\033[0m"
EXCLUDES = [":!*.inc", ":!vcpkg/**"]
SOURCES = (".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx", ".inl")


# The internal bazel runs without progress and information: the output is clang-tidy's.
QUIET = ["--noshow_progress", "--ui_event_filters=-info,-progress,-debug,-warning"]


def bazel(command, *args):
    """A quiet bazel command; its stdout and stderr."""
    return subprocess.run([os.environ.get("BAZEL", "bazel"), command, *QUIET, *args], text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def failures(stderr):
    """The source files that clang-tidy could not analyze, with clang's first error for each, from bazel's output; other
    errors of bazel as they are."""
    result, current = [], None
    for line in stderr.splitlines():
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        match = re.match(r"ERROR: .*: clang-tidy //[^ ]+: (\S+) failed", line)
        if match:
            current = [match.group(1), ""]
            result.append(current)
        elif current is not None and not current[1] and re.match(r"\S+:\d+:\d+: error: ", line):
            current[1] = re.sub(r"^\S*?/(?:root|execroot/_main)/", "", line)
        elif line.startswith("ERROR: ") and "clang-tidy //" not in line and "Build did NOT complete" not in line:
            result.append([line, ""])
    return result


def warnings_as_errors(config):
    """The checks of .clang-tidy's WarningsAsErrors as a predicate (globs, '-' removes; the last match wins)."""
    value = yaml.safe_load(config.read_text()).get("WarningsAsErrors", "") or ""
    globs = [g.strip() for g in re.split(r"[,\n]", value) if g.strip()]

    def is_error(check):
        result = False
        for glob in globs:
            negative = glob.startswith("-")
            if fnmatch.fnmatchcase(check, glob.lstrip("-")):
                result = not negative
        return result

    return is_error


def changed_lines(root, base):
    """{file: set of changed line numbers} of `git diff -U0 <base>`."""
    diff = subprocess.run(["git", "diff", "-U0", base, "--", *EXCLUDES], cwd=root, text=True,
                          stdout=subprocess.PIPE, check=True).stdout
    lines, current = {}, None
    for line in diff.splitlines():
        if line.startswith("+++ "):
            current = None if line[4:] == "/dev/null" else line[6:]
        elif line.startswith("@@") and current:
            match = re.match(r"@@ -\S+ \+(\d+)(?:,(\d+))? @@", line)
            start, count = int(match.group(1)), int(match.group(2) or "1")
            lines.setdefault(current, set()).update(range(start, start + count))
    return {f: l for f, l in lines.items() if l}


def targets_of(files):
    """The C++ targets whose sources or headers are the given files."""
    files = [f for f in files if f.endswith(SOURCES) and f.startswith("nes-")]
    if not files:
        return []
    known = bazel("query", "--keep_going", "set(%s)" % " ".join(files)).stdout.split()
    if not known:
        return []
    query = 'kind("cc_(library|binary|test)", rdeps(//..., set(%s), 1))' % " ".join(known)
    return bazel("query", query).stdout.split()


def build(targets, bazel_flags):
    """Builds the aspect for the targets; the paths of the findings files (from the Build Event Protocol)."""
    with tempfile.NamedTemporaryFile(suffix=".json") as events:
        result = bazel("build", "--config=tidy", "--keep_going", "--show_result=0",
                       f"--build_event_json_file={events.name}", *bazel_flags, "--", *targets)
        files, sets = [], {}
        for line in Path(events.name).read_text().splitlines():
            event = json.loads(line)
            if "namedSet" in event.get("id", {}):
                sets[event["id"]["namedSet"]["id"]] = event["namedSetOfFiles"]
        for named in sets.values():
            for f in named.get("files", []):
                if f["name"].endswith(".yaml") and ".tidy/" in f["name"]:
                    files.append(Path(*f.get("pathPrefix", []), f["name"]))
    return result.returncode, failures(result.stderr), files


def source_path(path):
    """A path of a finding as a path in the repository (clang-tidy reports the action's absolute paths)."""
    match = re.match(r".*?/(?:root|execroot/_main)/(.*)", path)
    return match.group(1) if match else path


def line_and_column(root, path, offset, cache={}):
    if path not in cache:
        try:
            cache[path] = (root / path).read_bytes()
        except OSError:
            cache[path] = None
    content = cache[path]
    if content is None:
        return 0, 0
    line = content.count(b"\n", 0, offset) + 1
    return line, offset - (content.rfind(b"\n", 0, offset) + 1) + 1


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--diff", nargs="?", const="HEAD", metavar="BASE", help="the changes against BASE (default HEAD)")
    parser.add_argument("--fix", action="store_true", help="apply the fixes of the findings")
    parser.add_argument("--report", default="bazel-bin/clang-tidy-report.txt", help="the output without colors")
    parser.add_argument("--export-fixes", help="write the fixes of the findings (YAML)")
    parser.add_argument("bazel_flags", nargs="*", help="flags for bazel build (after --)")
    args = parser.parse_args()
    root = Path(subprocess.run(["git", "rev-parse", "--show-toplevel"], text=True, stdout=subprocess.PIPE,
                               check=True).stdout.strip())
    os.chdir(root)
    is_error = warnings_as_errors(root / ".clang-tidy")

    if args.diff:
        lines = changed_lines(root, args.diff)
        print(f"{BOLD}clang-tidy-diff: changes covered (base: 'git diff {args.diff}'){RESET}")
        for f in sorted(lines):
            print(f"  {f}: {len(lines[f])} lines")
        targets = targets_of(sorted(lines))
        if not targets:
            print("  (no C++ sources of NebulaStream in the changes: nothing to do)")
            return 0
    else:
        lines = None
        print(f"{BOLD}clang-tidy: every C++ source file of NebulaStream{RESET}")
        targets = ["//..."]
    print()
    status, failed, files = build(targets, args.bazel_flags)

    findings, seen = [], set()
    for f in files:
        # A failed clang-tidy run (--keep_going) leaves no file: the bazel output names it.
        if not f.exists():
            continue
        document = yaml.safe_load(f.read_text()) if f.stat().st_size else None
        for diagnostic in (document or {}).get("Diagnostics", []) or []:
            message = diagnostic["DiagnosticMessage"]
            path = source_path(message.get("FilePath", ""))
            if not path or path.startswith("bazel-out/"):
                continue
            line, column = line_and_column(root, path, message.get("FileOffset", 0))
            if lines is not None and line not in lines.get(path, ()):
                continue
            key = (path, message.get("FileOffset"), diagnostic["DiagnosticName"])
            if key in seen:
                continue
            seen.add(key)
            findings.append((path, line, column, diagnostic, is_error(diagnostic["DiagnosticName"])))

    findings.sort(key=lambda x: (x[0], x[1], x[2]))
    output = []
    for path, line, column, diagnostic, error in findings:
        level = f"{RED}error{RESET}" if error else f"{YELLOW}warning{RESET}"
        text = diagnostic["DiagnosticMessage"]["Message"]
        output.append(f"{path}:{line}:{column}: {level}: {text} [{diagnostic['DiagnosticName']}]")
    errors = sum(1 for x in findings if x[4])
    output.append("")
    output.append(f"{BOLD}clang-tidy: {len(findings)} findings, {errors} errors (WarningsAsErrors){RESET}")
    if failed:
        output.append(f"{RED}clang-tidy could not analyze {len(failed)} files:{RESET}")
        output += [f"  {source}" + (f"\n    {error}" if error else "") for source, error in failed]
    elif status != 0:
        output.append(f"{RED}bazel failed (exit status {status}): run the build itself for its output{RESET}")
    print("\n".join(output))
    Path(args.report).write_text(re.sub(r"\x1b\[[0-9;]*m", "", "\n".join(output)) + "\n")
    print(f"{BOLD}clang-tidy: report written to {args.report}{RESET}")

    if args.export_fixes or args.fix:
        diagnostics = []
        for path, _, _, diagnostic, _ in findings:
            diagnostic = dict(diagnostic)
            message = dict(diagnostic["DiagnosticMessage"])
            message["FilePath"] = str(root / path)
            message["Replacements"] = [dict(r, FilePath=str(root / source_path(r["FilePath"])))
                                       for r in message.get("Replacements", []) or []]
            diagnostic["DiagnosticMessage"] = message
            diagnostics.append(diagnostic)
        fixes = {"MainSourceFile": "", "Diagnostics": diagnostics}
        if args.export_fixes:
            Path(args.export_fixes).parent.mkdir(parents=True, exist_ok=True)
            Path(args.export_fixes).write_text(yaml.safe_dump(fixes, sort_keys=False))
        if args.fix:
            directory = Path(tempfile.mkdtemp())
            (directory / "fixes.yaml").write_text(yaml.safe_dump(fixes, sort_keys=False))
            bazel("build", "@llvm_distribution//:bin/clang-apply-replacements", *args.bazel_flags)
            output_base = bazel("info", "output_base").stdout.strip()
            tool = Path(output_base) / "external/+llvm_distribution+llvm_distribution/bin/clang-apply-replacements"
            subprocess.run([str(tool), str(directory)], check=True)
            shutil.rmtree(directory)
            print(f"{BOLD}clang-tidy: fixes applied{RESET}")
    return 1 if errors or status != 0 else 0


if __name__ == "__main__":
    sys.exit(main())
