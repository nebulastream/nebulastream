---
title: "NebuLi: Single-Node Deployment"
weight: 50
---

1. **`nes-repl-embedded`** runs the coordinator and a default worker in the same process.
2. **`nes-cli`** starts, stops, or inspects queries on a worker in a separate process.

Both interfaces support JSON output for programmatic access.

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

---

## `nes-repl-embedded` (Interactive REPL)

### Starting the REPL

```bash
# Embedded mode (single-node)
nes-repl-embedded -d -f JSON
```

**Flags:**

- `-d` - Debug mode with detailed logging
- `-f <format>` - Output format: `JSON` for programmatic access, `TEXT` for tabular format (default: `TEXT`)
- `--on-exit <behavior>` controls when the REPL exits.
  - `DO_NOTHING` (default) waits up to 15 seconds for new queries to start.
  - `WAIT_FOR_QUERY_TERMINATION` waits for all queries to finish.
  - `STOP_QUERIES` stops all running queries and waits for them to finish.
- `-e <behavior>` - Error handling behavior
  - `FAIL_FAST` - Exit with non-zero code on first error (default for non-interactive mode)
  - `RECOVER` - Ignore errors and continue (default for interactive mode)
  - `CONTINUE_AND_FAIL` - Continue execution but return non-zero exit code at the end

### Embedded Mode

Each session starts with its own in-memory catalog.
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

For distributed, multi-worker deployments, see [NebuLi: Distributed Deployment]({{< ref "Distributed" >}}).
