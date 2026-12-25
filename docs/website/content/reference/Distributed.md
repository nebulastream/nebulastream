---
title: "NebuLi: Distributed Deployment"
weight: 60
---

NebulaStream provides two primary frontend interfaces for distributed deployments:

1. **`nes-repl`** - Distributed query controller for multi-node deployments via interactive REPL
2. **`nes-cli`** - Stateless one-shot CLI for deploying and controlling queries from topology files

Both interfaces support JSON output for programmatic access.

---

## `nes-repl` (Interactive REPL)

### Starting the REPL

```bash
nes-repl -d -f JSON
```

**Flags:**

- `-d` - Debug mode with detailed logging
- `-f <format>` - Output format: `JSON` for programmatic access, `TEXT` for tabular format (default: `TEXT`)
- `-s <address>` - Server address to connect to (default: `localhost:8080`)
- `--on-exit <behavior>` - Behavior when REPL exits (default: `DO_NOTHING`)
  - `DO_NOTHING` - Exit immediately, leaving queries running on workers
  - `WAIT_FOR_QUERY_TERMINATION` - Wait for all queries to finish before exiting
  - `STOP_QUERIES` - Stop all running queries and wait for termination before exiting
- `-e <behavior>` - Error handling behavior
  - `FAIL_FAST` - Exit with non-zero code on first error (default for non-interactive mode)
  - `RECOVER` - Ignore errors and continue (default for interactive mode)
  - `CONTINUE_AND_FAIL` - Continue execution but return non-zero exit code at the end

### Distributed Mode

Distributed mode requires explicit worker registration/removal before deploying queries.
Set `SOURCE.WORKER` and `SINK.WORKER` to the registered worker name. Use `SHOW WORKERS WHERE NAME = 'sink_node'` to look up its current addresses.
If the worker moves, run `DROP WORKER WHERE NAME = 'sink_node'`, wait for removal to finish, then register the same name with the new addresses. Existing sources and sinks keep their placement.
Every `CREATE WORKER` statement requires a name, including when you use `IF NOT EXISTS`.
Queries are always deployed based on the most recent topology state.

> [!NOTE]
> `nes-repl` does not create or start workers - they must be started independently before registration.

> [!WARNING]
> Removing workers from the topology will not terminate running queries.
> In general the behavior around changing topologies is not yet specified.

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

## `nes-cli` (One-Shot Topology Controller)

NES-CLI deploys and manages queries based on YAML topology files. Each invocation performs one command and exits.
The coordinator persists the catalog across invocations in `$XDG_STATE_HOME/nebulastream/coordinator.db`
or `$HOME/.local/state/nebulastream/coordinator.db` when `XDG_STATE_HOME` is unset or relative.

No command resets the catalog.
To start from an empty catalog, stop the running queries and delete the catalog directory:

```bash
rm -rf "${XDG_STATE_HOME:-$HOME/.local/state}/nebulastream"
```

Deleting the catalog does not stop a query on a worker.
The query keeps running, and `stop` and `status` no longer find it.

### Basic Usage

```bash
# Display help
nes-cli --help

# Dump topology (validate and print parsed topology)
nes-cli -s topology.yaml dump
nes-cli -d -s topology.yaml dump  # With debug output

# Start query from topology file
nes-cli -s topology.yaml start

# Start ad-hoc query (override topology query)
nes-cli -s topology.yaml start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'

# Check query status
nes-cli -s topology.yaml status <query-id>

# Stop query
nes-cli -s topology.yaml stop <query-id>

# Stop multiple queries
nes-cli -s topology.yaml stop <query-id-1> <query-id-2> <query-id-3>

# Use environment variable for topology file
export NES_TOPOLOGY_FILE=topology.yaml
nes-cli dump
nes-cli start

# Read topology from stdin
cat topology.yaml | nes-cli -s - dump
cat topology.yaml | nes-cli -s - start
cat topology.yaml | nes-cli -s - start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
cat topology.yaml | nes-cli -s - status <query-id>
cat topology.yaml | nes-cli -s - stop <query-id>

# Works with Docker too
cat topology.yaml | docker run -i nes-cli -s - start
cat topology.yaml | docker run -i nes-cli -s - dump
cat topology.yaml | docker run -i nes-cli -s - stop <query-id>
cat topology.yaml | docker run -i nes-cli -s - status <query-id>
```

**Flags:**

- `-t <file>` - Topology file path, or `-` to read from stdin
- `-d` - Debug mode with detailed logging

**Topology File Resolution Order:**

The CLI looks for the topology file in the following priority order:
1. `-t <file>` flag - Explicitly specified file path, or `-t -` to read from stdin
2. `NES_TOPOLOGY_FILE` environment variable
3. `topology.yaml` in current directory
4. `topology.yml` in current directory

### Topology File Format

Topology files define the complete system state in YAML format, including workers, logical sources, physical sources,
and sinks. The `query` field can contain 0, 1, or multiple query statements:

- **Omitted**: No queries in topology file (use ad-hoc query via command line argument)
- **Single query**: `query: | SELECT ...` (string)
- **Multiple queries**: `query: [...]` (array of strings)

> [!NOTE]
> Providing a query via the command line (e.g., `nes-cli -s topology.yaml start 'SELECT ...'`) will override any queries
> defined in the topology file's `query` field.

**Example: Single Query Topology**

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

**Example: Multi-Worker Topology with Data Routing**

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

The topology file supports an optional `models` section for registering ML models. Models are registered before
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

For the equivalent SQL syntax and full usage examples, see the [Query API]({{< ref "APIConcepts" >}}) guide.

### Query Management

**Checking Status:**

```bash
nes-cli -s topology.yaml status <query-id>
```

Returns JSON array with query status information:

```json
[
  {
    "query_id": "amazing_stallion",
    "query_status": "Running"
  },
  {
    "grpc_addr": "worker-1:8080",
    "query_status": "Running"
  },
  {
    "grpc_addr": "worker-2:8080",
    "query_status": "Running"
  }
]
```

**Query Status Values:**

- `"Running"` - Query is actively processing
- `"PartiallyStopped"` - Some query instances have stopped (e.g., source reached end of stream)
- `"Unreachable"` - Cannot reach one or more workers. Affected LocalQueries will have the `ConnectionError` state.

**Stopping Queries:**

```bash
# Stop single query
nes-cli -s topology.yaml stop <query-id>

# Stop multiple queries
nes-cli -s topology.yaml stop <id1> <id2> <id3>
```
