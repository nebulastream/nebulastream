# NebulaStream Frontend Reference

This document describes the verified functionality of NebulaStream's frontend interfaces as validated by automated
tests.

## Table of Contents

- [Overview](#overview)
- [Identifier Case Sensitivity](#identifier-case-sensitivity)
- [NES-REPL (Interactive REPL)](#nes-repl-interactive-repl)
    - [Starting the REPL](#starting-the-repl)
    - [Embedded Mode](#embedded-mode)
    - [Distributed Mode](#distributed-mode)
- [NES-CLI (One-Shot CLI)](#nes-cli-one-shot-cli)
    - [Basic Usage](#basic-usage)
    - [Setup File Format](#setup-file-format)
    - [Query Management](#query-management)

---

## Overview

Each frontend runs its own coordinator.

1. **`nes-repl-embedded`** runs the coordinator and a default worker in the same process.
2. **`nes-repl`** deploys queries to remote workers.
3. **`nes-cli`** runs one command to start, stop, or inspect queries on remote workers.

The coordinator stores workers, sources, sinks, models, and queries in its catalog.

The REPLs print JSON with `-f JSON`, and `nes-cli status` prints JSON.

### Version information

Every non-test binary accepts `--version` / `-v` and prints build metadata (git commit incl. `+dirty`, build
timestamp/type, sanitizer, compiler and effective flags, stdlib, log level, vcpkg baseline) — useful when reporting
issues or debugging remote deployments.

---

## Identifier Case Sensitivity

Unquoted SQL identifiers are case-insensitive and normalized to uppercase. For example, `stream`, `STREAM`, and
`StReAm` all refer to the same identifier.

Double-quoted identifiers are case-sensitive and preserve their exact spelling. Consequently, `"stream"` is distinct
from the unquoted identifier `stream` and from `"Stream"`. This applies to source, sink, field, alias, and configuration
key names in both REPL variants and the CLI. An unquoted identifier matches a quoted identifier only when the quoted
spelling matches its uppercase-normalized form; for example, `stream` matches `"STREAM"` but not `"stream"`.

```sql
CREATE LOGICAL SOURCE "quotedSource" ("mixedValue" UINT64);
CREATE SINK "quotedSink" ("projectedValue" UINT64) TYPE Void SET ('NATIVE' AS OUTPUT_FORMATTER."TYPE");

SELECT "mixedValue" AS "projectedValue"
FROM "quotedSource"
INTO "quotedSink";
```

Double quotes delimit identifiers; single quotes delimit string values. For example, `"status"` refers to a field,
whereas `'status'` is a string literal.

CLI setup files must include the SQL double quotes as part of the YAML string when defining a case-sensitive
identifier:

```yaml
logical:
  - name: '"quotedSource"'
    schema:
      - name: '"mixedValue"'
        type: UINT64

physical:
  - logical: '"quotedSource"'
    # ...
```

For quoted identifiers, JSON responses and CSV schema headers contain the preserved spelling without the surrounding
SQL double quotes. For example, `"mixedValue"` is reported as `mixedValue`.

---

## NES-REPL (Interactive REPL)

### Starting the REPL

```bash
# Embedded mode (single-node)
nes-repl-embedded -d -f JSON

# Distributed mode (multi-node)
nes-repl -d -f JSON
```

`nes-repl` reopens the [persistent catalog](#persistent-coordinator-catalog) that it shares with `nes-cli`.
Each `nes-repl-embedded` session starts with its own in-memory catalog.

**Flags:**

- `-d`, `--debug` - Debug mode with detailed logging
- `-f <format>` - Output format: `JSON` for programmatic access, `TEXT` for tabular format (default: `TEXT`)
- `--on-exit <behavior>` controls when the REPL exits.
  - `DO_NOTHING` (default) waits up to 15 seconds for new queries to start.
    Queries on remote workers continue after the REPL exits.
  - `WAIT_FOR_QUERY_TERMINATION` waits for all queries to finish.
  - `STOP_QUERIES` stops all running queries and waits for them to finish.
- `-e`, `--error-behaviour <behavior>` - Error handling behavior
  - `FAIL_FAST` - Exit with non-zero code on first error (default for non-interactive mode)
  - `RECOVER` - Ignore errors and continue (default for interactive mode)
  - `CONTINUE_AND_FAIL` - Continue execution but return non-zero exit code at the end
- `-w`, `--workerConfig <file>` - YAML file with fully qualified optimizer options (`optimizer.*`) and,
  for `nes-repl-embedded`, worker options (`worker.*`)
- `-- <options>` - The same options on the command line, e.g. `-- --optimizer.join_strategy=HASH_JOIN`.
  They must not set an option that the `-w` file also sets.

> [!NOTE]
> Remote workers need separate gRPC and data addresses.
> The coordinator sends commands to the gRPC address.
> Workers exchange records over the data address.
> Sources, sinks, and downstream links refer to workers by name.
>
> ```bash
> nes-single-node-worker -- --grpc=0.0.0.0:8080 --data_address=<dns-name/ip>:9090
> ```

### Embedded Mode

The embedded REPL registers `EMBEDDED` as the default worker for sources and sinks.
The coordinator calls each worker directly in the REPL process.

To register another worker, omit `HOST` and give it a unique `DATA` address,
for example `CREATE WORKER local_node SET ('localhost:9091' AS DATA);`.

For embedded workers, `SHOW WORKERS` displays a blank `host_addr` in text and `null` in JSON.

> [!NOTE]
> Embedded workers exit with the REPL.
> Use `--on-exit STOP_QUERIES` to stop running queries before the workers exit.

#### Basic Workflow Example

```sql
-- 1. Create a logical source schema
CREATE LOGICAL SOURCE endless(ts UINT64);

-- 2. Create a physical source (data generator)
CREATE PHYSICAL SOURCE FOR endless
TYPE Generator
SET(
    'ALL' as GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
    'CSV' as INPUT_FORMATTER."TYPE",
    'emit_rate 10' AS GENERATOR_SOURCE.GENERATOR_RATE_CONFIG,
    10000000 AS GENERATOR_SOURCE.MAX_RUNTIME_MS,
    1 AS GENERATOR_SOURCE.SEED,
    'SEQUENCE UINT64 0 10000000 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA
);

-- 3. Create a sink (file output)
CREATE SINK someSink(TS UINT64)
TYPE File
SET(
    'out.csv' as FILE_SINK.FILE_PATH,
    'CSV' as OUTPUT_FORMATTER."TYPE"
);

-- 4. Check queries (should be empty initially)
SHOW QUERIES;
-- Returns: {"command": "SHOW QUERIES", "columns": [...], "rows": []}

-- 5. Submit a query
SELECT TS FROM ENDLESS INTO SOMESINK;
-- Returns: {"command": "CREATE QUERY", "columns": [...], "rows": [{"id": 1, "state": "Pending", ...}]}

-- 6. View running queries
SHOW QUERIES;
-- Returns: one row per query, see the structure below
-- Query states: "Pending" | "Started" | "Running" | "Completed" | "Stopped" | "Failed"

-- 7. Filter queries by ID
SHOW QUERIES WHERE ID = 1;

-- 8. Drop a query
DROP QUERY WHERE ID = 1;
-- Returns: {"command": "DROP QUERY", "columns": [...], "rows": [{"id": 1, "state": "Running", ...}]}

-- 9. Verify cleanup, once the query has stopped
SHOW QUERIES;
-- Returns: {"command": "SHOW QUERIES", "columns": [...], "rows": []}
```

**Expected Response Structure:**

Every statement returns one table.
`command` is the type of the statement, `columns` lists the columns in order, and each entry of `rows` is an object with one key per column.
A statement without a match returns the columns and no rows.
With `-f JSON`, the REPL prints each table as one line of JSON.
Formatted, e.g., with `jq`, the result of step 6 is:

```json
{
  "command": "SHOW QUERIES",
  "columns": [
    {
      "name": "id"
    },
    {
      "name": "name"
    },
    {
      "name": "state"
    },
    {
      "name": "start_timestamp"
    },
    {
      "name": "stop_timestamp"
    },
    {
      "name": "error"
    },
    {
      "name": "sql"
    }
  ],
  "rows": [
    {
      "id": 1,
      "name": "DF69227B-CF1C-415F-BB9F-9B75C125AFFE",
      "state": "Running",
      "start_timestamp": "2026-12-08T10:34:49.725Z",
      "stop_timestamp": null,
      "error": null,
      "sql": "SELECT TS FROM ENDLESS INTO SOMESINK"
    }
  ]
}
```

With `-f TEXT`, the REPL prints the same columns as a text table, with the timestamps in local time and only the first 60 characters of `sql`.

### Distributed Mode

Distributed mode requires explicit worker registration/removal before deploying queries.
Set `SOURCE.WORKER` and `SINK.WORKER` to the registered worker name. Use `SHOW WORKERS WHERE NAME = 'sink_node'` to look up its current addresses.
If the worker moves, run `DROP WORKER WHERE NAME = 'sink_node'`, wait for removal to finish, then register the same name with the new addresses. Existing sources and sinks keep their placement.
Every `CREATE WORKER` statement requires a name, including when you use `IF NOT EXISTS`.
Queries are always deployed based on the most recent topology state.

> [!NOTE]
> `nes-repl` does not create or start workers - they must be started independently before registration.

> [!WARNING]
> `DROP WORKER` fails the worker's fragments that have not terminated, and with them their queries.
> The coordinator tries to stop those fragments on the worker, but gives up after a few seconds when the worker is unreachable.

#### Single Worker Example

```sql
-- 1. Register a worker node
CREATE WORKER sink_node SET ('sink-node:8080' AS HOST, 'sink-node:9090' AS DATA);
-- Returns: {"command": "CREATE WORKER", "columns": [...], "rows": [{"name": "sink_node", "host_addr": "sink-node:8080", "data_addr": "sink-node:9090", ...}]}

-- 2. Create logical source
CREATE LOGICAL SOURCE endless(ts UINT64);

-- 3. Place the physical source on sink_node
CREATE PHYSICAL SOURCE FOR endless
TYPE Generator
SET(
    'ALL' as GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
    'CSV' as INPUT_FORMATTER."TYPE",
    'emit_rate 10' AS GENERATOR_SOURCE.GENERATOR_RATE_CONFIG,
    10000000 AS GENERATOR_SOURCE.MAX_RUNTIME_MS,
    'sink_node' AS SOURCE.WORKER,  -- Select the worker by name
    1 AS GENERATOR_SOURCE.SEED,
    'SEQUENCE UINT64 0 10000000 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA
);

-- 4. Place the sink on sink_node
CREATE SINK someSink(TS UINT64)
TYPE File
SET(
    'out.csv' as FILE_SINK.FILE_PATH,
    'CSV' as OUTPUT_FORMATTER."TYPE",
    'sink_node' AS SINK.WORKER  -- Select the worker by name
);

-- 5. Deploy query
SELECT TS FROM ENDLESS INTO SOMESINK;
```

`SHOW QUERIES` returns one row per query with the state of the whole query.

#### Complex Multi-Node Example (8-Node Topology)

```sql
-- worker creation (multi-statement)
CREATE WORKER sink_node SET ('sink-node:8080' AS HOST, 'sink-node:9090' AS DATA);
CREATE WORKER source_node_1 SET ('source-node-1:8080' AS HOST, 'source-node-1:9090' AS DATA,
    'intermediate_node_1' AS "DOWNSTREAM");
CREATE WORKER source_node_2 SET ('source-node-2:8080' AS HOST, 'source-node-2:9090' AS DATA,
    'intermediate_node_1' AS "DOWNSTREAM");
CREATE WORKER source_node_3 SET ('source-node-3:8080' AS HOST, 'source-node-3:9090' AS DATA,
    'intermediate_node_2' AS "DOWNSTREAM");
CREATE WORKER source_node_4 SET ('source-node-4:8080' AS HOST, 'source-node-4:9090' AS DATA,
    'intermediate_node_2' AS "DOWNSTREAM");
CREATE WORKER source_node_5 SET ('source-node-5:8080' AS HOST, 'source-node-5:9090' AS DATA,
    'intermediate_node_2' AS "DOWNSTREAM");
CREATE WORKER intermediate_node_1 SET ('intermediate-node-1:8080' AS HOST, 'intermediate-node-1:9090' AS DATA,
    'sink_node' AS "DOWNSTREAM");
CREATE WORKER intermediate_node_2 SET ('intermediate-node-2:8080' AS HOST, 'intermediate-node-2:9090' AS DATA,
    'sink_node' AS "DOWNSTREAM");

-- Deploy multiple queries to different nodes
SELECT ID, VALUE, TIMESTAMP
FROM Generator(..., 'source_node_1' AS SOURCE.WORKER, ...)
INTO Print('sink_node' AS SINK.WORKER, ...);

SELECT ID, VALUE, TIMESTAMP
FROM Generator(..., 'source_node_5' AS SOURCE.WORKER, ...)
INTO Print('sink_node' AS SINK.WORKER, ...);

-- Verify query distribution
SHOW QUERIES;
-- Returns: two rows, one per query

-- Drop specific query
DROP QUERY WHERE ID = 1;
```

---

## NES-CLI (One-Shot CLI)

`nes-cli` runs one command and exits.
Each invocation starts a coordinator in its own process, runs the command, and stops the coordinator.

### Persistent coordinator catalog

`nes-repl` and `nes-cli` store workers, sources, sinks, models, and queries in the same SQLite file.
Only one coordinator can open it at a time.
Close the remote REPL before you use the CLI.
For example, you can start a query in the REPL, exit, and run `nes-cli status` to find it.

If `XDG_STATE_HOME` is an absolute path, the catalog is at `$XDG_STATE_HOME/nebulastream/coordinator.db`.
Otherwise, the coordinator uses `$HOME/.local/state/nebulastream/coordinator.db`.
To keep separate catalogs, use a different absolute path for each deployment.

> [!NOTE]
> Remote workers can continue running queries while the coordinator is offline.
> Use `nes-cli status -w 5` to wait up to five seconds for current worker reports.

#### Resetting the catalog

Run `nes-cli reset` to clear the shared catalog.
This permanently removes all registrations, source and sink definitions, models, and query history.
The command keeps the ID sequences so a worker's old status reports cannot refer to new queries.
Reset fails if another coordinator has the catalog open or any query fragment is unfinished.

```bash
nes-cli status
nes-cli stop <query-id-1> <query-id-2>
nes-cli reset
```

`start` and `dump` keep an existing remote worker, logical source or sink.
They print a warning when the setup file defines it differently, and the edited definition takes effect after a reset.

### Basic Usage

```bash
nes-cli [-d] [-s <setup.yaml>] <command>
```

```bash
# Display help
nes-cli --help

# Print the plans of the setup file's queries without starting them
nes-cli -s setup.yaml dump
nes-cli -d -s setup.yaml dump  # With debug output

# Start the queries of the setup file, and wait until they run
nes-cli -s setup.yaml start

# Start an ad-hoc query in place of the setup file's queries
nes-cli -s setup.yaml start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'

# Wait until the queries have completed, not only until they run
nes-cli -s setup.yaml start --until-completed

# Show the status of one query, or of all queries
nes-cli status <query-id>
nes-cli status

# Stop queries
nes-cli stop <query-id>
nes-cli stop <query-id-1> <query-id-2> <query-id-3>

# Use an environment variable for the setup file
export NES_SETUP_FILE=setup.yaml
nes-cli dump
nes-cli start

# Read the setup file from stdin
cat setup.yaml | nes-cli -s - dump
cat setup.yaml | nes-cli -s - start
```

**Flags:**

- `-s`, `--setup <file>` - Setup file path, or `-` to read from stdin
- `-d`, `--debug` - Debug mode with detailed logging

**Commands:**

- `start [--until-completed] [<query>...]` - Applies the setup file and starts the given queries, or the setup file's queries when none are given.
  Prints the id of each started query on its own line.
  Waits up to 15 seconds until every query runs, or with `--until-completed`, without a time limit until every query has completed.
- `stop [-w <seconds>] <query-id>...` - Stops the queries and waits until they have terminated, for 15 seconds or the given time.
- `status [-w <seconds>] [<query-id>...]` - Prints the queries as JSON, all queries when no id is given.
  With `-w`, it first waits up to the given time until the workers have reported the state of every fragment that has not terminated.
- `reset` [clears the shared catalog](#resetting-the-catalog) after all query fragments have finished.
- `dump [<query>...]` - Applies the setup file and prints the plans of the given queries, or of the setup file's queries.

Only `start` and `dump` read the setup file.

**Setup File Resolution Order:**

The CLI looks for the setup file in the following priority order:
1. `-s <file>` flag - Explicitly specified file path, or `-s -` to read from stdin
2. `NES_SETUP_FILE` environment variable
3. `setup.yaml` in current directory
4. `setup.yml` in current directory

### Setup File Format

Setup files define workers, logical sources, physical sources, sinks, and models in YAML format.
Each command that reads the file creates only what does not exist in the catalog yet.
The `workers` field is required.
Give each worker a unique `name`, a unique gRPC address in `host`, and a unique `data_address`.
The two addresses must differ.
Use the worker name in the `worker` field of sources and sinks and in other workers' `downstream` lists.
The `query` field can contain 0, 1, or multiple query statements:

- **Omitted**: No queries in the setup file (use ad-hoc query via command line argument)
- **Single query**: `query: | SELECT ...` (string)
- **Multiple queries**: `query: [...]` (array of strings)

> [!NOTE]
> Providing a query via the command line (e.g., `nes-cli -s setup.yaml start 'SELECT ...'`) will override any queries
> defined in the setup file's `query` field.

**Example: Single Query Setup**

```yaml
query: |
  SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    worker: worker-1
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { type: NATIVE }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    worker: worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 10
      stop_generator_when_sequence_finishes: NONE
      seed: 1
      generator_schema: |
        NORMAL_DISTRIBUTION FLOAT64 0 1

workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

**Example: Multiple Queries in a Single Setup File**

```yaml
query:
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    worker: worker-1
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { type: NATIVE }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    worker: worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 1000
      stop_generator_when_sequence_finishes: NONE
      seed: 1
      generator_schema: |
        NORMAL_DISTRIBUTION FLOAT64 0 1

workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

**Example: Ad-hoc Query (No Query in the Setup File)**

```yaml
# No query field - the setup file only defines infrastructure

sinks:
  - name: VOID_SINK
    worker: worker-1
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { type: NATIVE }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    worker: worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 10
      stop_generator_when_sequence_finishes: NONE
      seed: 1
      generator_schema: |
        NORMAL_DISTRIBUTION FLOAT64 0 1

workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

```bash
# Provide query as command line argument
nes-cli -s setup.yaml dump 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
nes-cli -s setup.yaml start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
```

**Example: Multi-Worker Setup with Data Routing**

```yaml
query: |
  SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    worker: worker-2 # sink located at worker-2
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { type: NATIVE }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    worker: worker-1 # source located at worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    type: Generator
    source_config:
      generator_rate_type: FIXED
      generator_rate_config: emit_rate 1000
      stop_generator_when_sequence_finishes: NONE
      seed: 1
      generator_schema: |
        NORMAL_DISTRIBUTION FLOAT64 0 1

workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
    downstream: [ worker-2 ]  # Route data to worker-2
  - name: worker-2
    host: worker-2:8080
    data_address: worker-2:9090
    max_operators: 10000
```

### Model Registration

The setup file supports an optional `models` section for registering ML models. Models are registered before
queries are submitted, so they can be referenced by `MODEL_INFERENCE` in the query.

```yaml
models:
  - name: iris
    path: /path/to/iris.onnx
    input:
      - name: p1
        type: FLOAT32
      - name: p2
        type: FLOAT32
      - name: p3
        type: FLOAT32
      - name: p4
        type: FLOAT32
    output:
      - name: setosa
        type: FLOAT32
      - name: versicolor
        type: FLOAT32
      - name: virginica
        type: FLOAT32
```

Each model entry requires:
- `name` - Identifier used in `MODEL_INFERENCE(name, ...)` queries
- `path` - Absolute path to an `.onnx` model file (must exist at registration time)
- `input` - List of input fields with name and type (must match the model's input tensor)
- `output` - List of output fields with name and type (must match the model's output tensor)

For the equivalent SQL syntax and full usage examples, see `guide/query_api.md`.

**Example: Complete Setup File with Model Inference**

```yaml
query: |
  SELECT * FROM MODEL_INFERENCE(iris, stream) INTO result

models:
  - name: iris
    path: /data/model/iris.onnx
    input:
      - name: p1
        type: FLOAT32
      - name: p2
        type: FLOAT32
      - name: p3
        type: FLOAT32
      - name: p4
        type: FLOAT32
    output:
      - name: setosa
        type: FLOAT32
      - name: versicolor
        type: FLOAT32
      - name: virginica
        type: FLOAT32

sinks:
  - name: result
    worker: worker-1
    schema:
      - name: stream$p1
        type: FLOAT32
      - name: stream$p2
        type: FLOAT32
      - name: stream$p3
        type: FLOAT32
      - name: stream$p4
        type: FLOAT32
      - name: SETOSA
        type: FLOAT32
      - name: VERSICOLOR
        type: FLOAT32
      - name: VIRGINICA
        type: FLOAT32
    type: Print
    parser_config:
      type: CSV

logical:
  - name: stream
    schema:
      - name: p1
        type: FLOAT32
      - name: p2
        type: FLOAT32
      - name: p3
        type: FLOAT32
      - name: p4
        type: FLOAT32

physical:
  - logical: stream
    worker: worker-1
    parser_config:
      type: CSV
      field_delimiter: ","
    type: generator
    source_config:
      generator_schema: NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,
      stop_generator_when_sequence_finishes: NONE

workers:
  - name: worker-1
    host: worker-1:8080
    data_address: worker-1:9090
```

### Query Management

**Checking Status:**

```bash
nes-cli status <query-id>

# Wait up to 5 seconds until the workers have reported the state of every fragment that has not terminated
nes-cli status -w 5 <query-id>
```

Returns a JSON array with one entry per query.
Each entry lists the query's fragments, one per worker that runs a part of the query,
and each fragment has the state of its worker in `worker_state`.
An abridged example:

```json
[
  {
    "id": 1,
    "sql": "SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK",
    "state": "Running",
    "error": null,
    "fragments": [
      {
        "id": 1,
        "worker": "WORKER-1",
        "current_state": "Running",
        "desired_state": "Completed",
        "worker_state": "Active"
      }
    ]
  }
]
```

**Query States:**

- `"Pending"`, `"Started"` - The query is being deployed to its workers
- `"Running"` - Every fragment of the query runs or has completed
- `"Completed"` - The query ended by itself, e.g. because its sources reached the end of their streams
- `"Stopped"` - The query was stopped
- `"Failed"` - A fragment failed, and `error` holds the first failure and its worker

**Worker States:** `"Pending"`, `"Active"`, `"Unreachable"`, `"Removed"`.

**Stopping Queries:**

```bash
# Stop single query
nes-cli stop <query-id>

# Stop multiple queries, and wait up to 30 seconds until they have terminated
nes-cli stop -w 30 <id1> <id2> <id3>
```
