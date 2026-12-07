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
- [NES-CLI (One-Shot Topology Controller)](#nes-cli-one-shot-topology-controller)
    - [Basic Usage](#basic-usage)
    - [Topology File Format](#topology-file-format)
    - [Query Management](#query-management)

---

## Overview

NebulaStream provides three primary frontend interfaces:

1. **`nes-repl-embedded`** - Single-node embedded worker with local query execution via interactive REPL
2. **`nes-repl`** - Distributed query controller for multi-node deployments via interactive REPL
3. **`nes-cli`** - Stateless one-shot CLI for deploying and controlling queries from topology files

All interfaces support JSON output for programmatic access.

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
CREATE SINK "quotedSink" ("projectedValue" UINT64) TYPE Void;

SELECT "mixedValue" AS "projectedValue"
FROM "quotedSource"
INTO "quotedSink";
```

Double quotes delimit identifiers; single quotes delimit string values. For example, `"status"` refers to a field,
whereas `'status'` is a string literal.

CLI topology files must include the SQL double quotes as part of the YAML string when defining a case-sensitive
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

**Flags:**

- `-d` - Debug mode with detailed logging
- `-f <format>` - Output format: `JSON` for programmatic access, `TEXT` for tabular format (default: `TEXT`)
- `-s <address>` - Server address to connect to (default: `localhost:8080`). Not required for `nes-repl-embedded`.
- `--on-exit <behavior>` - Behavior when REPL exits (default: `DO_NOTHING`)
  - `DO_NOTHING` - Exit immediately, leaving queries running on workers
  - `WAIT_FOR_QUERY_TERMINATION` - Wait for all queries to finish before exiting
  - `STOP_QUERIES` - Stop all running queries and wait for termination before exiting
- `-e <behavior>` - Error handling behavior
  - `FAIL_FAST` - Exit with non-zero code on first error (default for non-interactive mode)
  - `RECOVER` - Ignore errors and continue (default for interactive mode)
  - `CONTINUE_AND_FAIL` - Continue execution but return non-zero exit code at the end

### Embedded Mode

The embedded mode runs queries locally on a single embedded worker. By default, the worker is identified internally as
`localhost:8080` (virtual address - no actual network port is allocated).

Sources and sinks are automatically placed on the single node. No `HOST` configuration is required.

> [!NOTE]
> **Starting a worker:** Each worker is started with separate gRPC and data addresses:
> ```bash
> nes-single-node-worker -- --grpc=0.0.0.0:8080 --data_address=<dns-name/ip>:9090
> ```
> The gRPC address (port 8080 by convention) is the address used to identify workers in topology files and for source/sink placement. The data address (port 9090 by convention) is used internally for data transfer between workers.

> [!NOTE]
> In embedded mode, terminating the REPL also terminates the embedded worker. This means `--on-exit DO_NOTHING` and `--on-exit STOP_QUERIES` behave identically - all queries will be terminated when the REPL exits.

#### Basic Workflow Example

```sql
-- 1. Create a logical source schema
CREATE LOGICAL SOURCE endless(ts UINT64);

-- 2. Create a physical source (data generator)
CREATE PHYSICAL SOURCE FOR endless
TYPE Generator
SET(
    'ALL' as "SOURCE".STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
    'CSV' as INPUT_FORMATTER."TYPE",
    'emit_rate 10' AS "SOURCE".GENERATOR_RATE_CONFIG,
    10000000 AS "SOURCE".MAX_RUNTIME_MS,
    1 AS "SOURCE".SEED,
    'SEQUENCE UINT64 0 10000000 1' AS "SOURCE".GENERATOR_SCHEMA
);

-- 3. Create a sink (file output)
CREATE SINK someSink(TS UINT64)
TYPE File
SET(
    'out.csv' as "SINK".FILE_PATH,
    'CSV' as "SINK".OUTPUT_FORMAT
);

-- 4. Check queries (should be empty initially)
SHOW QUERIES;
-- Returns: []

-- 5. Submit a query
SELECT TS FROM ENDLESS INTO SOMESINK;
-- Returns: [{"query_id":"<query-id>"}]

-- 6. View running queries
SHOW QUERIES;
-- Returns: Array with global and local query instances
-- Query statuses: "Running" | "Registered" | "Started"

-- 7. Filter queries by ID
SHOW QUERIES WHERE ID = '<query-id>';

-- 8. Drop a query
DROP QUERY WHERE ID = '<query-id>';

-- 9. Verify cleanup
SHOW QUERIES;
-- Returns: []
```

**Expected Response Structure:**

```json
{
  "query_id": "amazing_stallion",
  "query_status": "Running",
  "running": {
    "formatted": "2025-11-18 15:06:57.377000",
    "since_epoch": 1763478417377000,
    "unit": "microseconds"
  },
  "started": {
    "formatted": "2025-11-18 15:06:57.369000",
    "since_epoch": 1763478417369000,
    "unit": "microseconds"
  },
  "stopped": {
    "formatted": "1970-01-01 00:00:00.000000",
    "since_epoch": 0,
    "unit": "microseconds"
  }
}
```

### Distributed Mode

Distributed mode requires explicit worker registration/removal before deploying queries.
The `HOST` configuration is required for all sources and sinks to specify their target worker.
Queries are always deployed based on the most recent topology state.

> [!NOTE]
> `nes-repl` does not create or start workers - they must be started independently before registration.

> [!WARNING]
> Removing workers from the topology will not terminate running queries.
> In general the behavior around changing topologies is not yet specified.

#### Single Worker Example

```sql
-- 1. Register a worker node
CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA);
-- Returns: [{"worker":"sink-node:8080"}]

-- 2. Create logical source
CREATE LOGICAL SOURCE endless(ts UINT64);

-- 3. Create physical source with host specification
CREATE PHYSICAL SOURCE FOR endless
TYPE Generator
SET(
    'ALL' as "SOURCE".STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
    'CSV' as INPUT_FORMATTER."TYPE",
    'emit_rate 10' AS "SOURCE".GENERATOR_RATE_CONFIG,
    10000000 AS "SOURCE".MAX_RUNTIME_MS,
    'sink-node:8080' AS "SOURCE"."HOST",  -- Specify target host (gRPC address)
    1 AS "SOURCE".SEED,
    'SEQUENCE UINT64 0 10000000 1' AS "SOURCE".GENERATOR_SCHEMA
);

-- 4. Create sink with host specification
CREATE SINK someSink(TS UINT64)
TYPE File
SET(
    'out.csv' as "SINK".FILE_PATH,
    'CSV' as "SINK".OUTPUT_FORMAT,
    'sink-node:8080' AS "SINK"."HOST"  -- Specify target host (gRPC address)
);

-- 5. Deploy query
SELECT TS FROM ENDLESS INTO SOMESINK;
```

Query status shows one global query status as well as potentially multiple local query statuses (one per worker).

#### Complex Multi-Node Example (8-Node Topology)

```sql
-- worker creation (multi-statement)
CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA);
CREATE WORKER 'source-node-1:8080' SET ('source-node-1:9090' AS DATA,
    'intermediate-node-1:8080' AS "DOWNSTREAM");
CREATE WORKER 'source-node-2:8080' SET ('source-node-2:9090' AS DATA,
    'intermediate-node-1:8080' AS "DOWNSTREAM");
CREATE WORKER 'source-node-3:8080' SET ('source-node-3:9090' AS DATA,
    'intermediate-node-2:8080' AS "DOWNSTREAM");
CREATE WORKER 'source-node-4:8080' SET ('source-node-4:9090' AS DATA,
    'intermediate-node-2:8080' AS "DOWNSTREAM");
CREATE WORKER 'source-node-5:8080' SET ('source-node-5:9090' AS DATA,
    'intermediate-node-2:8080' AS "DOWNSTREAM");
CREATE WORKER 'intermediate-node-1:8080' SET ('intermediate-node-1:9090' AS DATA,
    'sink-node:8080' AS "DOWNSTREAM");
CREATE WORKER 'intermediate-node-2:8080' SET ('intermediate-node-2:9090' AS DATA,
    'sink-node:8080' AS "DOWNSTREAM");

-- Deploy multiple queries to different nodes
SELECT ID, VALUE, TIMESTAMP
FROM Generator(..., 'source-node-1:8080' AS "SOURCE"."HOST", ...)
INTO Print('sink-node:8080' AS "SINK"."HOST", ...);

SELECT ID, VALUE, TIMESTAMP
FROM Generator(..., 'source-node-5:8080' AS "SOURCE"."HOST", ...)
INTO Print('sink-node:8080' AS "SINK"."HOST", ...);

-- Verify query distribution
SHOW QUERIES;
-- Returns: 8 total queries (2 global + 6 local instances across nodes)

-- Drop specific query
DROP QUERY WHERE ID='<query-id>';
```

---

## NES-CLI (One-Shot Topology Controller)

NES-CLI is a "stateless" CLI tool for deploying and managing queries based on YAML topology files. Unlike the REPL, `nes-cli` performs single operations and exits. The CLI is stateless in the sense that source/sink catalogs and topology configuration are always loaded from YAML files—nothing is persisted between invocations.

> [!NOTE]
> **Implementation Detail:** To enable query management across CLI invocations, the CLI maintains an internal mapping of global query IDs to local query instances in `$XDG_STATE_HOME/nebucli/` (or `$HOME/.local/state/nebucli/`). This is an implementation detail and should not be relied upon.

### Basic Usage

```bash
# Display help
nes-cli --help

# Dump topology (validate and print parsed topology)
nes-cli -t topology.yaml dump
nes-cli -d -t topology.yaml dump  # With debug output

# Start query from topology file
nes-cli -t topology.yaml start

# Start ad-hoc query (override topology query)
nes-cli -t topology.yaml start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'

# Check query status
nes-cli -t topology.yaml status <query-id>

# Stop query
nes-cli -t topology.yaml stop <query-id>

# Stop multiple queries
nes-cli -t topology.yaml stop <query-id-1> <query-id-2> <query-id-3>

# Use environment variable for topology file
export NES_TOPOLOGY_FILE=topology.yaml
nes-cli dump
nes-cli start

# Read topology from stdin
cat topology.yaml | nes-cli -t - dump
cat topology.yaml | nes-cli -t - start
cat topology.yaml | nes-cli -t - start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
cat topology.yaml | nes-cli -t - status <query-id>
cat topology.yaml | nes-cli -t - stop <query-id>

# Works with Docker too
cat topology.yaml | docker run -i nes-cli -t - start
cat topology.yaml | docker run -i nes-cli -t - dump
cat topology.yaml | docker run -i nes-cli -t - stop <query-id>
cat topology.yaml | docker run -i nes-cli -t - status <query-id>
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
> Providing a query via the command line (e.g., `nes-cli -t topology.yaml start 'SELECT ...'`) will override any queries
> defined in the topology file's `query` field.

**Example: Single Query Topology**

```yaml
query: |
  SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    host: worker-1:8080
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    host: worker-1:8080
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
  - host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

**Example: Multiple Queries in Single Topology**

```yaml
query:
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK
  - SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    host: worker-1:8080
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    host: worker-1:8080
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
  - host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

**Example: Ad-hoc Query (No Query in Topology)**

```yaml
# No query field - topology only defines infrastructure

sinks:
  - name: VOID_SINK
    host: worker-1:8080
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    host: worker-1:8080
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
  - host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
```

```bash
# Provide query as command line argument
nes-cli -t topology.yaml dump 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
nes-cli -t topology.yaml start 'SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK'
```

**Example: Multi-Worker Topology with Data Routing**

```yaml
query: |
  SELECT * FROM GENERATOR_SOURCE INTO VOID_SINK

sinks:
  - name: VOID_SINK
    host: worker-2:8080 # sink located at worker-2
    schema:
      - name: DOUBLE
        type: FLOAT64
    type: Void
    config: { }
    parser_config: { }

logical:
  - name: GENERATOR_SOURCE
    schema:
      - name: DOUBLE
        type: FLOAT64

physical:
  - logical: GENERATOR_SOURCE
    host: worker-1:8080 # source located at worker-1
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
  - host: worker-1:8080
    data_address: worker-1:9090
    max_operators: 10000
    downstream: [ worker-2:8080 ]  # Route data to worker-2
  - host: worker-2:8080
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
- `input` - List of input fields with name and type
- `output` - List of output fields with name and type

The fields of each side map to the model's tensors in one of two ways:
- All fields `VARSIZED`: one field per tensor, in the order of the model's tensors. A field holds the raw bytes of its
  tensor in the tensor's element type, for example the `i64` token ids and attention mask of a transformer export. If an
  input has a dynamic dimension besides the batch (a sequence length), the size of the field determines it.
- All fields `FLOAT32`: one field per element of the model's only tensor, which must be a static `f32` tensor.

If the fields do not fit, the error message lists the model's tensors with name, element type and shape.

For the equivalent SQL syntax and full usage examples, see `guide/query_api.md`.

### Function Registration

The topology file supports an optional `functions` section for registering scalar UDFs, the YAML counterpart of
`CREATE FUNCTION`. Functions are registered before queries are submitted, so queries can call them by name.

```yaml
functions:
  - name: yuyv_to_jpg
    execution: INLINE
    entrypoint: demo_udfs.yuyv_to_jpg
    args:
      - { name: image, type: VARSIZED }
      - { name: width, type: UINT64 }
      - { name: height, type: UINT64 }
    returns: VARSIZED
```

Each function entry requires:
- `name` - Identifier used to call the function in queries
- `entrypoint` - `module.function`. For `INLINE`, the frontend compiles the function when it registers it and looks up the
  module in the directories of `--udf-import-path`; later changes to the module take effect when the
  function is registered again. Compiled functions are kept in an on-disk cache and reused while the source, the modules
  it imports and the NES binaries are unchanged. The cache is in `$XDG_CACHE_HOME/nebulastream/udf-cache`; for an embedded worker,
  `worker.python_udf.compile_cache` turns it off and `worker.python_udf.compile_cache_megabytes` limits its size.
  For measurements, `worker.python_udf.compile_stats_path` names a file that each compile appends one JSON line to: the
  time of each phase, the size of the LLVM module after each step and the state of the compiler
  (`nes-python-udf/benchmark/harness/compile_stats.py` reads it).
- `args` - Ordered list of arguments with name and type (names are documentation only; arguments match by position). As
  in a schema, an argument is NOT NULL unless it sets `nullable: true`. A function receives a nullable argument as `None`
  for NULL (`Optional[T]` for `INLINE`). For NULL in a NOT NULL argument, the result is NULL and the function does not run,
  in every execution. (In `CREATE FUNCTION`, an argument is nullable unless declared `NOT NULL`, as a column.)
- `returns` - Return type (a UDF result is always nullable)

Each entry may also set:
- `execution` - Where the function runs. `INLINE` compiles the entrypoint module into the query pipeline with Codon. In SQL, `EXECUTION INLINE COMPILER NUMBA` compiles it with Numba instead; the frontend then needs the Python executable of an environment with Numba (`--udf-numba-python` of `nes-repl`, `worker.python_udf.numba_python` with an embedded worker). `EXECUTION INLINE COMPILER CODON PYTHON_COMPAT` compiles a Codon UDF with the CPython semantics that cost time (integer `//` and `%` round down, checked float math); see the design document.
  `IN_PROCESS`, the default, runs it in the CPython interpreter embedded in the worker. `OUT_OF_PROCESS` runs it
  in a separate Python process: the python of `worker.python_udf.process_venv` or else of `worker.python_udf.venv`, `python3`
  without them. The worker imports the modules from the directories of `--udf-import-path`, which must exist on its machine.
- `language` - The language of the function. `PYTHON`, the default, is the only one.

See `design/20260708_Scalar_UDF_Support.md` for the UDF model.

**Where a function finds its modules**

```sql
CREATE FUNCTION parse_host (url VARSIZED) RETURNS VARSIZED EXECUTION INLINE ENTRYPOINT 'web_udfs.parse_host'
SET ('/opt/udfs:/opt/shared' AS IMPORT_PATHS, '/usr/lib/python3.14' AS LIBRARY_PATHS, '/opt/overlays' AS OVERLAY_PATHS);
```

Each option is a list of directories, separated by `:`. They belong to the function and travel with it to the worker.
- `IMPORT_PATHS` - The directories of your modules, searched before the ones of `--udf-import-path`. They work for every `EXECUTION`.
  The functions that run `IN_PROCESS` share one Python interpreter, so two modules of the same name do not work there.
- `LIBRARY_PATHS` - Directories of pure-Python libraries that a Codon function can import, for example the standard library of CPython.
- `OVERLAY_PATHS` - Replacements for parts of these libraries that Codon cannot compile, see `nes-python-udf/codon-overlays/README.md`.

**Vectorized functions (pandas)**

A Python function with `EXECUTION IN_PROCESS` or `OUT_OF_PROCESS` can take a whole batch of rows in one call:

```sql
CREATE FUNCTION upper (s VARSIZED) RETURNS VARSIZED EXECUTION IN_PROCESS ENTRYPOINT 'my_udfs.upper'
SET ('PANDAS' AS CALLING_CONVENTION);
```

```python
def upper(s):  # s is a pandas.Series with the values of the whole batch
    return s.str.upper()
```

- Each argument is a `pandas.Series`, also a constant. `VARSIZED` and `CHAR` values are `str`. pandas decides the other types, for
  example an `INT64` column with NULLs becomes a float Series with `NaN`.
- The function returns a `Series`, a numpy array or a list with one value per row. `None` and `NaN` are NULL.
- The function gets NULLs also in `NOT NULL` arguments of the batch: it must handle them itself.
- The venv of `worker.python_udf.venv` must contain pandas and pyarrow.
- Not possible with `EXECUTION INLINE`, aggregate and table-valued functions, or `BYTES` arguments.
- `CALLING_CONVENTION 'ROW'` (the default) calls the function once per row.

**Table-valued functions**

A function created with `RETURNS TABLE (...)` returns any number of records per call. Use it in `FROM`, over its input:

```sql
CREATE FUNCTION split_words (text VARSIZED NOT NULL) RETURNS TABLE (word VARSIZED NOT NULL, position INT64 NOT NULL)
EXECUTION INLINE ENTRYPOINT 'my_udfs.split_words';

SELECT id, word, position FROM split_words((SELECT id, text FROM texts)) INTO result;
SELECT word FROM split_words(texts) INTO result;
```

```python
def split_words(text):
    for position, word in enumerate(text.split()):
        yield word, position
```

- NebulaStream calls the function once for each input record. Each item that the function yields or returns is an output
  record: the input record with the columns of the function added. If the function yields no item, the input record has no
  output record.
- An item is a tuple with one value for each column. If the function has one column, an item can also be the value itself.
- The arguments are the fields of the input that have the names of the arguments. The types must agree. A `NOT NULL`
  argument needs a field that is not nullable (use `ASSERT_NOT_NULL`). A nullable argument receives `None` for NULL.
- A column is nullable unless it is declared `NOT NULL`. `None` in a nullable column is NULL; in a `NOT NULL` column it is
  an error.
- The column names must not be names of fields of the input.
- Only `EXECUTION INLINE` with the Codon compiler is available for table-valued functions. The YAML `functions` section
  does not support them yet.
- A scalar function cannot be used in `FROM`, and a table-valued function cannot be used in an expression.

**Example: Complete Topology with Model Inference**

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
    host: worker-1:8080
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
    config:
      output_format: CSV
    parser_config: { }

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
    host: worker-1:8080
    parser_config:
      type: CSV
      field_delimiter: ","
    type: generator
    source_config:
      generator_schema: NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,NORMAL_DISTRIBUTION FLOAT64 0 1,
      stop_generator_when_sequence_finishes: NONE

workers:
  - data_address: worker-1:9090
    host: worker-1:8080
```

### Query Management

**Checking Status:**

```bash
nes-cli -t topology.yaml status <query-id>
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
nes-cli -t topology.yaml stop <query-id>

# Stop multiple queries
nes-cli -t topology.yaml stop <id1> <id2> <id3>
```
