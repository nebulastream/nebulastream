# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path


TIMEOUT = 60
SQL = """\
CREATE LOGICAL SOURCE events(event_key UINT32 NOT NULL, event_id UINT32 NOT NULL);
CREATE PHYSICAL SOURCE FOR events TYPE TCP SET(
    '127.0.0.1' AS TCP_SOURCE.SOCKET_HOST, {port} AS TCP_SOURCE.SOCKET_PORT,
    100 AS TCP_SOURCE.FLUSH_INTERVAL_MS, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE LOGICAL SOURCE lookup(lookup_key UINT32 NOT NULL, label VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR lookup TYPE File SET(
    'lookup.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE",
    '|' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER,
    'BOUNDED' AS "SOURCE".BOUNDEDNESS, TRUE AS "SOURCE".REFRESHABLE);
CREATE SINK joined(event_id UINT32 NOT NULL, label VARSIZED NOT NULL) TYPE File SET(
    'joined.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT event_id, label FROM (SELECT * FROM events)
JOIN TABLE (SELECT * FROM lookup) ON event_key = lookup_key INTO joined;
"""


def await_rows(joined, repl, expected):
    deadline = time.monotonic() + TIMEOUT
    while repl.poll() is None and time.monotonic() < deadline:
        if joined.exists():
            rows = joined.read_text().splitlines(keepends=True)[1:]
            if len(rows) >= len(expected) and all(row.endswith("\n") for row in rows):
                if sorted(rows) == sorted(expected):
                    return
                raise RuntimeError(f"Expected joined rows {expected!r}, got {rows!r}")
        time.sleep(0.05)
    raise RuntimeError(f"Did not receive joined rows {expected!r} while the stream was open")


def check_refresh(executable, mode):
    command = [executable, "--persistent", "-f", "JSON"]
    lookup = Path("lookup.csv")
    joined = Path("joined.csv")
    expected = ["1,old\n"]
    lookup.write_text("1|old\n")
    with socket.socket() as listener, Path("repl.log").open("w") as log, Path("refresh.sql").open("w+") as sql:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(TIMEOUT)
        sql.write(SQL.format(port=listener.getsockname()[1]))
        sql.seek(0)
        repl = subprocess.Popen(
            [*command, "--on-exit", "WAIT_FOR_QUERY_TERMINATION", "--",
             f"--worker.default_query_execution.execution_mode={mode}"],
            stdin=sql,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            stream, _ = listener.accept()
            with stream:
                stream.settimeout(TIMEOUT)
                stream.sendall(b"1,1\n")
                await_rows(joined, repl, expected)
                replacement = Path("lookup.next")
                replacement.write_text("1|new\n1|another\n")
                replacement.replace(lookup)
                stream.sendall(b"1,2\n")
                expected += ["2,new\n", "2,another\n"]
                await_rows(joined, repl, expected)
                stream.shutdown(socket.SHUT_WR)
                if repl.wait(timeout=TIMEOUT) != 0:
                    raise RuntimeError(f"REPL exited with status {repl.returncode} after TCP EOF")
        finally:
            if repl.poll() is None:
                repl.kill()
                repl.wait()

        status = subprocess.run(
            command, input="SHOW QUERIES;\n", text=True, stdout=subprocess.PIPE, stderr=log, timeout=TIMEOUT, check=True
        )
        queries = json.loads(status.stdout)["Queries"]
        if len(queries) != 1 or queries[0]["query"]["state"] != "Completed":
            raise RuntimeError(f"Expected one completed query after TCP EOF, got {queries!r}")
        rows = joined.read_text().splitlines(keepends=True)[1:]
        if sorted(rows) != sorted(expected):
            raise RuntimeError(f"Expected joined rows {expected!r}, got {rows!r}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    repl, mode, workdir = sys.argv[1:]
    os.chdir(workdir)
    os.environ["XDG_STATE_HOME"] = str(Path.cwd() / ".xdg-state")
    try:
        check_refresh(repl, mode)
    except Exception:
        for path in (Path("repl.log"), Path("nes-repl.log")):
            if path.exists():
                print(f"{mode}: {path}", file=sys.stderr)
                print("\n".join(path.read_text(errors="replace").splitlines()[-60:]), file=sys.stderr)
        raise
    print(f"{mode}: joined both lookup revisions and completed after TCP EOF")
