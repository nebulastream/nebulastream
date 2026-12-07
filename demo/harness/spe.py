# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The interface between a workload and a stream processing engine (SPE).

A workload tells an engine everything about a run in a Run: its parameters and its streams. An engine joins the suite
through an adapter (demo/spes/<engine>.py) that implements Spe, and implements each workload in
<workload>/spe/<engine>.py. The suite saves what the engine got (run.json) and what it runs (its plan) in the run
directory, so that every run shows both.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol

from harness.util import logger

log = logger("suite")


@dataclass(frozen=True)
class Stream:
    """A TCP stream between the workload and the engine. The workload listens on `port`, and the engine connects."""

    name: str
    direction: str  # "in": the engine reads it; "out": the engine writes it
    port: int
    format: str  # "nut/mjpeg" or "nut/h264": a NUT stream of video frames; "jsonl": one JSON object per line
    fields: dict[str, str] = field(default_factory=dict)  # jsonl: the keys of every line (any case) and their JSON types
    doc: str = ""


@dataclass
class Run:
    """Everything an engine gets for one run of a workload, saved as run.json in the run directory."""

    workload: str  # the package that implements the workload, e.g. "pong"
    params: dict[str, Any]  # the workload's parameters, as JSON
    streams: dict[str, Stream]  # by name
    host: str  # where the engine reaches the workload's ports, e.g. host.docker.internal from a container
    dir: Path  # the run directory: the engine leaves what it deployed and its logs here

    def to_json(self) -> dict[str, Any]:
        return {"workload": self.workload, "host": self.host, "params": self.params, "streams": [asdict(s) for s in self.streams.values()]}


class Spe(Protocol):
    """An engine adapter: everything the suite needs to run one stream processing engine. One adapter object serves one
    run: the suite calls plan(), then deploy() (on a thread, while the workload already listens), then stop()."""

    name: str
    status: str  # what it is doing right now, in a few words (the viewer shows it)

    def plan(self, run: Run) -> dict[str, str]:
        """What the engine will run for run.workload, as files (name -> text) that the suite saves in the run directory:
        its sources, sinks and queries or jobs, as the engine reads them. No side effects."""
        ...

    def deploy(self, run: Run) -> None:
        """Starts the engine and runs the plan: it connects to every stream in run.streams, reads the "in" streams and
        writes the "out" streams. Returns once everything runs, so that the workload may start; raises if it cannot."""
        ...

    def stop(self) -> None:
        """Stops the engine and leaves its logs in the run directory. Also called after a failed or unfinished deploy."""
        ...


class Engine:
    """Runs an adapter for one run: saves run.json and the plan in the run directory, then deploys, on a thread when the
    workload has to keep going meanwhile (start) or right away (deploy)."""

    def __init__(self, spe: Spe, run: Run):
        self.spe, self.run = spe, run
        self.ready = threading.Event()
        self.failed = threading.Event()
        self.error: str | None = None
        self.deploy_s: float | None = None  # how long deploy() took: the engine's startup, including compiling the plan

    @property
    def status(self) -> str:
        return "running" if self.ready.is_set() else "failed" if self.failed.is_set() else self.spe.status

    def start(self) -> Engine:
        threading.Thread(target=self.deploy, name=f"{self.spe.name}-deploy", daemon=True).start()
        return self

    def deploy(self) -> bool:
        try:
            self.run.dir.mkdir(parents=True, exist_ok=True)
            (self.run.dir / "run.json").write_text(json.dumps(self.run.to_json(), indent=2) + "\n")
            for name, text in self.spe.plan(self.run).items():
                (self.run.dir / name).write_text(text)
            t0 = time.monotonic()
            self.spe.deploy(self.run)
            self.deploy_s = time.monotonic() - t0
            self.ready.set()
            return True
        except Exception as e:  # noqa: BLE001 — every failure ends up in the panel and the log
            self.error = f"{type(e).__name__}: {e}"
            self.failed.set()
            log(f"{self.spe.name} failed:", self.error)
            return False

    def stop(self) -> None:
        try:
            self.spe.stop()
        except Exception as e:  # noqa: BLE001
            log(f"{self.spe.name} did not stop cleanly:", f"{type(e).__name__}: {e}")
