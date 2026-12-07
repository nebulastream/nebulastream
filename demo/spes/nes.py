# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""NebulaStream as an engine of the suite: a single-node worker in a Docker container, driven through the nebulastream
Python SDK (NES.embedded). What NES runs for a workload comes from <workload>/spe/nes.py as an NesDeployment (sources,
sinks and SQL queries); this adapter registers and starts it, and knows no workload."""

from __future__ import annotations

import contextlib
import importlib
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from harness.spe import Run
from harness.util import logger

log = logger("nes")


@dataclass
class NesDeployment:
    """What NES runs for a workload. A source or a sink is a dict of name, type, schema (field -> NES type), parser (its
    input or output format) and config (its options), as NES.source() and NES.sink() take them."""

    sources: list[dict[str, Any]]
    sinks: list[dict[str, Any]]
    stages: list[list[tuple[str, str]]]
    """The queries (name, SQL), in stages: every query of a stage runs before the next stage starts, because a query that
    reads a pipe fails when it starts before the query that writes the pipe."""


def implementation(run: Run) -> NesDeployment:
    """NES's implementation of the run's workload: deployment(run) of <workload>/spe/nes.py."""
    return importlib.import_module(f"{run.workload}.spe.nes").deployment(run)


class NesSpe:
    """The adapter. deploy() starts the container, registers the sources and sinks, and starts the queries stage by stage
    (plan §6.4 start order); a query counts as started once it runs on its worker (wait_running)."""

    name = "nes"

    def __init__(self, image: str, *, sdk: Any = None, query_timeout_s: float = 120.0):
        self.image = image
        self.sdk = sdk
        self.query_timeout_s = query_timeout_s
        self.nes: Any = None
        self.dir: Path | None = None
        self.handles: dict[str, Any] = {}
        self.status = "not started"

    def plan(self, run: Run) -> dict[str, str]:
        return {"deployment.sql": deployment_sql(implementation(run), run)}

    def _sdk(self) -> Any:
        if self.sdk is None:
            import nebulastream

            self.sdk = nebulastream
        return self.sdk

    def deploy(self, run: Run) -> None:
        d = implementation(run)
        sdk = self._sdk()
        self.dir = run.dir
        self.status = f"starting container {self.image}"
        log(self.status)
        _patch_sdk_host_gateway(sdk)
        # The SDK mounts the run directory into the container as /workdir.
        self.nes = sdk.NES.embedded(image=self.image, workdir=run.dir)
        for src in d.sources:
            self.nes.source(src["name"], src["schema"], src["type"], parser=src["parser"], config=src["config"])
        for sink in d.sinks:
            add_sink(self.nes, sdk, sink)
        for stage in d.stages:
            started = []
            for name, sql in stage:
                self.status = f"starting {name}"
                log(self.status)
                q = self.nes.query(sql)
                self.handles[name] = q
                started.append((name, q))
            for name, q in started:
                self.status = f"waiting for {name}"
                wait_running(q, timeout=self.query_timeout_s)
        log("queries running:", ", ".join(f"{n}={q.id}" for n, q in self.handles.items()))

    def query_states(self) -> dict[str, str]:
        out = {}
        for name, q in self.handles.items():
            try:
                out[name] = q.status().state
            except Exception as e:  # noqa: BLE001
                out[name] = f"? {e}"
        return out

    def save_logs(self, path: Path, tail: int = 2000) -> None:
        """The worker container's log (the SDK removes the container on close)."""
        with contextlib.suppress(Exception):
            runtime = self.nes._runtime
            path.write_text(runtime.docker.logs(runtime.container, tail=tail))

    def stop(self) -> None:
        if self.nes is not None:
            if self.dir is not None:
                self.save_logs(self.dir / "worker.log")
            with contextlib.suppress(Exception):
                self.nes.close()
            self.nes = None


def deployment_sql(d: NesDeployment, run: Run) -> str:
    """The deployment as NES SQL statements: the sources and sinks as the SDK registers them, then the queries by stage."""

    def value(v: Any) -> str:
        return str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else "'" + str(v).replace("'", "''") + "'"

    def schema(fields: dict[str, str]) -> str:
        return ", ".join(f"{name} {type_} NOT NULL" for name, type_ in fields.items())

    def options(x: dict[str, Any], formatter: str, plugin: str) -> str:
        fmt = x["parser"]["TYPE"]
        opts = [f"{value(fmt)} AS {formatter}.\"TYPE\""]
        opts += [f"{value(v)} AS {fmt}_{formatter}.\"{k}\"" for k, v in x["parser"].items() if k != "TYPE"]
        opts += [f"{value(v)} AS {x['type'].upper()}_{plugin}.\"{k}\"" for k, v in x["config"].items()]
        return "SET(\n    " + ",\n    ".join(opts) + "\n)"

    out = [
        f"-- What NebulaStream runs for this run of {run.workload}: {run.workload}/spe/nes.py, deployed by demo/spes/nes.py.",
        "-- The adapter registers the sources and sinks through the nebulastream SDK (which hands them to nes-cli as a",
        "-- topology file) and starts the queries stage by stage: every query of a stage runs before the next stage starts.",
        "",
    ]
    for src in d.sources:
        out.append(f"CREATE LOGICAL SOURCE {src['name']}({schema(src['schema'])});")
        out.append(f"CREATE PHYSICAL SOURCE FOR {src['name']} TYPE {src['type']} {options(src, 'INPUT_FORMATTER', 'SOURCE')};")
        out.append("")
    for sink in d.sinks:
        out.append(f"CREATE SINK {sink['name']}({schema(sink['schema'])}) TYPE {sink['type']} {options(sink, 'OUTPUT_FORMATTER', 'SINK')};")
        out.append("")
    for i, stage in enumerate(d.stages, 1):
        out.append(f"-- stage {i}")
        for name, sql in stage:
            out += [f"-- {name}", f"{sql};", ""]
    return "\n".join(out)


def add_sink(nes: Any, sdk: Any, sink: dict[str, Any]) -> None:
    """Adds a sink with an output format. NES.sink() of SDK 0.1.0.dev1 has no `parser` argument, but its Sink model
    serializes `parser_config`, which current nes-cli requires (the output formatter TYPE)."""
    try:
        nes.sink(sink["name"], sink["type"], sink["schema"], config=sink["config"], parser=sink["parser"])
        return
    except TypeError:
        pass
    s = nes.sink(sink["name"], sink["type"], sink["schema"], config=sink["config"])
    if sink["parser"]:
        target = next(x for x in nes._cluster.sinks if x.name == s.name)
        target.parser_config = {str(k): str(v) for k, v in sink["parser"].items()}


def wait_running(query: Any, timeout: float) -> None:
    """Waits until the query runs on its worker. The query's state says Running as soon as the worker has accepted it
    (its local state is then Started); only the local state Running means that its pipelines are compiled and its
    sources started. A pipe consumer receives data only from when its source started on, so a replay whose video
    starts earlier loses the first frames in the consumers that compile slowest."""
    deadline = time.monotonic() + timeout
    while True:
        status = query.wait(until={"Running"}, timeout=max(deadline - time.monotonic(), 0.0))
        local = [row.get("query_status") for row in status.local]
        if local and all(state == "Running" for state in local):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"query {query.id} is not yet running on its worker after {timeout}s: {local}")
        time.sleep(0.1)


def _patch_sdk_host_gateway(sdk: Any) -> None:
    """On Linux, `host.docker.internal` does not resolve inside a container unless it is mapped to the host gateway.
    Docker Desktop and Colima resolve it already. (Belongs into NES.embedded(); plan §6.6.)"""
    if not sys.platform.startswith("linux"):
        return
    docker_mod = sys.modules.get("nebulastream._docker")
    if docker_mod is None or getattr(docker_mod.Docker, "_pong_patched", False):
        return
    original = docker_mod.Docker._run

    def _run(self: Any, args: Sequence[str], **kw: Any) -> Any:
        args = list(args)
        if args and args[0] == "run" and "--add-host" not in args:
            args[1:1] = ["--add-host", "host.docker.internal:host-gateway"]
        return original(self, args, **kw)

    docker_mod.Docker._run = _run
    docker_mod.Docker._pong_patched = True
