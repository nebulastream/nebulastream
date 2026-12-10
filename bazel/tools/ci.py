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

"""Runs a profile of the test plan (bazel/ci/test_plan.yaml): one `bazel test` per entry, all at the same time, each in
its own Bazel server (an output base per config, as bazel.build/run/scripts recommends for concurrent invocations),
all on the same remote execution and cache. Then a summary.

    bazel run //:ci -- pr -- --config=remote            # the profile pr; flags after the second -- go to every bazel test
    bazel run //:ci -- pr --list                        # what each entry selects, without running
    bazel run //:ci -- nightly --only tsan -- --config=remote
    bazel run //:ci -- pr --jobs 2 -- --config=remote   # at most two servers at a time

Each run's output goes to <output base>.log. In a terminal, a block with a line per config (actions, tests, failures,
time) updates in place every second; failed tests and build errors appear above it as they happen, with their logs.
Without a terminal (CI), a line per running config every 30 s, and the failures as lines. The summary lists every
failed test with its log. The servers stay up for the next run.
"""
import argparse
import concurrent.futures
import hashlib
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import yaml

PLAN = Path("bazel/ci/test_plan.yaml")
QUIET = ["--noshow_progress", "--ui_event_filters=-info,-progress,-debug,-warning"]
# bazel test's exit codes (https://bazel.build/run/scripts#exit-codes).
STATUS = {0: "passed", 1: "build failed", 3: "tests failed", 4: "no tests", 8: "interrupted"}
# Bazel's progress line: "[12,345 / 29,184] 45 / 300 tests, 1 failed; Testing //...; 80s remote ... (3 actions running)".
PROGRESS = re.compile(r"\[([\d,]+) / ([\d,]+)\](?: (\d+) / (\d+) tests?(?:, (\d+) failed)?)?")
# The running actions in a progress line: "(108 actions, 103 running)" or "(3 actions running)".
RUNNING = re.compile(r"\((?:[\d,]+ actions?, )?([\d,]+)(?: actions?)? running\)")
# Paths below the output tree, shortened in the activity.
OUTPUT_TREE = re.compile(r"bazel-out/[^/ ]+/(?:bin|testlogs)/")
# A failed test: "FAIL: //pkg:test (Exit 1) (see /…/test.log)"; also TIMEOUT, NO STATUS, INCOMPLETE.
FAILED = re.compile(r"^(FAIL|TIMEOUT|NO STATUS|INCOMPLETE): (//\S+)(?:.*\(see (\S+)\))?")
# A build error, without Bazel's closing lines.
ERROR = re.compile(r"^ERROR: (?!Build did NOT complete|Couldn't start the build|Not all targets were built)(.*)")
PHASE = ("Analyzing", "Loading", "Computing", "Fetching")
# Without a terminal: an unchanged entry's progress line at most this often (seconds).
HEARTBEAT = 120
BOLD, RED, GREEN, DIM, RESET = "\033[1m", "\033[31m", "\033[32m", "\033[2m", "\033[0m"


@dataclass
class Entry:
    config: str
    flags: list
    query: str | None
    log: Path
    state: str = "waiting"  # waiting, running, done
    progress: str = ""  # Bazel's counter: actions, tests
    activity: str = ""  # what Bazel reported last: a phase (Analyzing, Fetching) or the oldest running action
    printed: str = ""  # the last progress line without a terminal, and when
    printed_at: float = 0.0
    start: float = 0.0
    elapsed: float = 0.0
    status: int | None = None
    count: int | None = None
    summary: str = ""
    failures: dict = field(default_factory=dict)  # label -> test log
    errors: list = field(default_factory=list)
    offset: int = 0
    partial: str = ""
    lock: threading.Lock = field(default_factory=threading.Lock)


class Display:
    """The output: events (lines that stay) and, in a terminal, a block with a line per entry, redrawn in place."""

    def __init__(self, entries, live, interval):
        self.entries, self.live, self.interval = entries, live, interval
        self.lock = threading.Lock()
        self.height = 0
        self.stop = threading.Event()

    def event(self, entry, message, color=""):
        with self.lock:
            self._clear()
            reset = RESET if self.live and color else ""
            print(f"{color if self.live else ''}[{entry.config}] {message}{reset}", flush=True)
            self._draw()

    def _clear(self):
        if self.live and self.height:
            sys.stdout.write(f"\033[{self.height}F\033[J")
        self.height = 0

    def _draw(self):
        if not self.live:
            return
        width = shutil.get_terminal_size().columns
        lines = []
        for e in self.entries:
            if e.state == "waiting":
                text = f"{DIM}  {e.config:15} waiting{RESET}"
            elif e.state == "running":
                text = f"  {e.config:15} {clock(time.monotonic() - e.start):>6}  {status_text(e)}"
                if e.failures:
                    text += f"  {RED}{len(e.failures)} failed{RESET}"
            else:
                color = GREEN if e.status in (0, 4) else RED
                text = f"  {e.config:15} {clock(e.elapsed):>6}  {color}{e.summary}{RESET}"
            lines.append(text[: width + 20])
        sys.stdout.write("\n".join(lines) + "\n")
        sys.stdout.flush()
        self.height = len(lines)

    def run(self):
        """Reads the logs of the running entries; redraws (terminal) or prints a line per entry (otherwise)."""
        last_lines = 0.0
        while not self.stop.wait(self.interval if self.live else 1.0):
            for e in self.entries:
                if e.state == "running":
                    self.scan(e)
            with self.lock:
                if self.live:
                    self._clear()
                    self._draw()
                elif time.monotonic() - last_lines >= self.interval:
                    # A line per entry when its status changed, else every HEARTBEAT seconds: the CI log shows what
                    # happens without a wall of repeated lines.
                    last_lines = time.monotonic()
                    for e in self.entries:
                        text = status_text(e)
                        if e.state == "running" and (text != e.printed or last_lines - e.printed_at >= HEARTBEAT):
                            e.printed, e.printed_at = text, last_lines
                            print(f"[{e.config}] {clock(last_lines - e.start)}  {text}", flush=True)

    def scan(self, e):
        """The new part of an entry's log: its progress, and failures and errors as events."""
        with e.lock:
            try:
                with e.log.open("rb") as f:
                    f.seek(e.offset)
                    chunk = f.read()
            except OSError:
                return
            e.offset += len(chunk)
            text = e.partial + chunk.decode(errors="replace").replace("\r", "\n")
            lines = text.split("\n")
            e.partial = lines.pop()
        # Complete lines only: a line cut off at the end of the chunk would show a cut-off activity.
        for line in lines:
            match = PROGRESS.search(line)
            if match:
                done, total, tests, all_tests, failed = match.groups()
                e.progress = f"{done} / {total} actions" + (f", {tests} / {all_tests} tests" if tests else "")
                e.activity = action_text(line[match.end():])
            elif line.startswith(PHASE):
                e.activity = " ".join(line.split(";")[0].split()).rstrip(" ,")
            elif line.startswith("INFO: Analyzed"):
                e.activity = ""
        for line in lines:
            failed = FAILED.match(line)
            if failed and failed.group(2) not in e.failures:
                e.failures[failed.group(2)] = failed.group(3) or ""
                self.event(e, f"{failed.group(1)} {failed.group(2)}  log: {failed.group(3) or '(see the run log)'}", RED)
            error = ERROR.match(line)
            if error and not line.startswith("ERROR: Couldn't"):
                e.errors.append(error.group(1))
                if len(e.errors) <= 3:
                    self.event(e, f"build error: {error.group(1)[:200]}", RED)
                elif len(e.errors) == 4:
                    self.event(e, f"more build errors: see {e.log}", RED)


def action_text(rest):
    """The action of a progress line (the part after the counter): "Testing //pkg:test; 80s remote (3 running)"."""
    running = RUNNING.search(rest)
    action = OUTPUT_TREE.sub("", rest.lstrip(" ;").split(" ... ")[0]).strip()
    if not action:
        return ""
    return f"{action[:110]}" + (f" ({running.group(1)} running)" if running and running.group(1) != "0" else "")


def status_text(e):
    """A running entry's status: the counter and what Bazel does, e.g. "1,234 / 5,678 actions · Analyzing: ..."."""
    return " · ".join(part for part in (e.progress, e.activity) if part) or "starting"


def clock(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    return f"{minutes}:{seconds:02}"


def run_entry(bazel, root, entry, bazel_flags, listing, display):
    """An entry: the query, if any, then bazel test, in the server of the entry's output base."""
    output_base = root / entry.config
    startup = [bazel, f"--output_base={output_base}"]
    entry.log.parent.mkdir(parents=True, exist_ok=True)
    # The log of the previous run would show as this run's progress until bazel test rewrites it.
    entry.log.write_text("")
    entry.offset, entry.partial = 0, ""
    entry.state, entry.start, entry.progress = "running", time.monotonic(), ""
    if entry.query:
        entry.activity = "query: the plan's selection"
        expression = f"({entry.query}) except attr(tags, '\\bmanual\\b', //...)"
        result = subprocess.run([*startup, "query", *QUIET, "--output=label", expression], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if result.returncode != 0:
            entry.log.write_text(result.stderr)
            entry.state, entry.status, entry.summary = "done", 1, "query failed"
            display.event(entry, f"query failed: see {entry.log}", RED)
            return
        pattern_file = Path(f"{output_base}.targets")
        pattern_file.write_text("\n".join(result.stdout.split()) + "\n")
        targets = [f"--target_pattern_file={pattern_file}"]
    else:
        targets = ["--", "//..."]
    command = [*startup, "test", *(["--nobuild"] if listing else []), *entry.flags, "--keep_going",
               "--skip_incompatible_explicit_targets", *bazel_flags, *targets]
    display.event(entry, f"started: {' '.join(entry.flags) or '(no flags)'}; log {entry.log}")
    with entry.log.open("w") as output:
        status = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT).returncode
    display.scan(entry)
    entry.elapsed = time.monotonic() - entry.start
    text = entry.log.read_text(errors="replace")
    found = re.findall(r"Found \d+ targets? and (\d+) test targets?", text)
    executed = re.findall(r"^Executed .*$", text, re.M)
    entry.count = int(found[-1]) if found else None
    entry.status = 0 if listing else status
    if listing:
        entry.summary = f"{entry.count} tests" if entry.count is not None else "listed"
    else:
        entry.summary = executed[-1] if executed else STATUS.get(status, f"exit status {status}")
        if status not in (0, 4) and not executed:
            entry.summary = STATUS.get(status, f"exit status {status}")
    entry.state = "done"
    display.event(entry, f"done after {clock(entry.elapsed)}: {entry.summary}", GREEN if entry.status in (0, 4) else RED)


def main():
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("profile", help="a profile of the test plan")
    parser.add_argument("--list", action="store_true", help="count what each entry selects (bazel test --nobuild)")
    parser.add_argument("--only", action="append", default=[], metavar="CONFIG", help="only the entries of this config")
    parser.add_argument("--jobs", type=int, default=0, help="at most this many servers at a time (default: all)")
    parser.add_argument("--progress", type=float, metavar="SECONDS",
                        help="the interval of the progress (default: 1 in a terminal, else 30)")
    parser.add_argument("--no-live", action="store_true", help="progress as lines, also in a terminal")
    parser.add_argument("--output-base-root", type=Path, help="where the servers' output bases are "
                        "(default: ~/.cache/bazel-ci/<hash of the workspace>)")
    args = parser.parse_args(argv[:split])
    bazel_flags = argv[split + 1:]
    bazel = os.environ.get("BAZEL", "bazel")

    plan = yaml.safe_load(PLAN.read_text())
    if args.profile not in plan["profiles"]:
        sys.exit(f"ci: no profile {args.profile!r} in {PLAN}; profiles: {', '.join(plan['profiles'])}")
    workspace = hashlib.sha256(str(Path.cwd()).encode()).hexdigest()[:12]
    root = args.output_base_root or Path.home() / ".cache" / "bazel-ci" / workspace
    entries = [Entry(e["config"], plan["configs"][e["config"]], e.get("tests"), Path(f"{root / e['config']}.log"))
               for e in plan["profiles"][args.profile] if not args.only or e["config"] in args.only]

    live = sys.stdout.isatty() and not args.no_live
    display = Display(entries, live, args.progress or (1.0 if live else 30.0))
    start = time.monotonic()
    threading.Thread(target=display.run, daemon=True).start()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs or len(entries)) as pool:
        for future in [pool.submit(run_entry, bazel, root, e, bazel_flags, args.list, display) for e in entries]:
            future.result()
    display.stop.set()
    with display.lock:
        display._clear()

    print(f"\n{BOLD if live else ''}=== {args.profile}: {clock(time.monotonic() - start)}{RESET if live else ''}")
    for e in entries:
        tests = f"{e.count} tests" if e.count is not None else ""
        print(f"  {e.config:15} {tests:>11}  {clock(e.elapsed):>6}  {e.summary}")
        for label, log in e.failures.items():
            print(f"      FAIL {label}\n           {log}")
        if e.errors:
            print(f"      {len(e.errors)} build errors, the first: {e.errors[0][:160]}\n           {e.log}")
    return 0 if all(e.status in (0, 4) for e in entries) else 1


if __name__ == "__main__":
    sys.exit(main())
