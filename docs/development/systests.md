# How to Systest
<img src="./systest_testfile.png" alt="Example Systest" title="Example Systest" width="80%"/>

## Requirements
This document assumes that you already have a working development setup for the nebulastream repository, as described in [development.md](./development.md).

## Setup
1. To set up the syntax highlighting in CLion, follow the [Syntax Highlighting Documentation](../../nes-systests/utils/SyntaxHighlighting/README.md).
2. To set up the Clion plugin for manually executing systests, follow the [Systest Plugin Documentation](../../nes-systests/utils/SystestPlugin/README.md).


## Write tests
All tests are written in custom test files of type `.test`.
These test files contain meta information about the test suite, define all required sinks and sources, provide, if necessary, the test input data, and define the actual test cases.
You can see an example test file at the top of this page.
The file begins with a brief documentation, followed by the definition of sources, sinks, and test cases via SQL statements.
Following, the individual parts are described.
Please refer to the existing `.test` files for additional examples.

### Comments
Lines that start with a hashtag (`#`) are comments and are mostly ignored by the systest. The only exception is the [documentation prefix](#documentation-prefix) at the beginning of the file.

### Documentation Prefix
Each test file starts with three lines with the following pattern:
```
# name: sources/FileMultiple.test
# description: Combine two files sources with different input formatter configurations
# groups: [Sources, Example]
```
All lines start with a hashtag indicating a [Comment](#comments).
The first line (starting with `# name:`) defines the name of the test suite, usually the relative path to the file from within the `nes-systests` folder.
The second line (starting with `# description:`) is a text that describes what the given test suite tests.
The third line (starting with `# groups:`) lists in brackets groups to which the given test suite belongs, such as "Sources", "Aggregation", or "Union".
Groups are used to select all test cases from this group for testing, or exclude test cases from within this group when executing all other tests.

### In-Test Worker Configuration
A test file can override worker configuration via `GlobalConfiguration`.
Listing multiple values runs every query of the file once per value:
```
GlobalConfiguration worker.default_query_execution.operator_buffer_size: [4096, 8192]
```
The example above executes the whole file twice, once with each buffer size.
Any worker configuration option can be set this way.
The available options are numerous and change over time, so we do not enumerate them here.
For the full set of keys, defaults, and accepted values, e.g., `default_query_execution.execution_mode` (`COMPILER` or `INTERPRETER`), see the worker configuration definitions starting at `nes-runtime/interface/Configuration/WorkerConfiguration.cpp`.

Optimizer options work the same way, e.g., the parameters of the operators, which the plan carries:
```
GlobalConfiguration optimizer.operators.window_join.page_size: [128]
```
The operators and their options are in `nes-query-compiler/interface/OperatorConfiguration.cpp`.

### Sources
Sources are created via SQL statements.
These statements may be written across multiple lines, but must be concluded with a semicolon or a trailing empty line.
You need to define logical and physical sources.

Logical sources define their schema, but no data input. A query to create a logical source can look like the following:

`CREATE LOGICAL SOURCE input(id UINT64, data FLOAT64);`.

Physical sources define concrete data inputs for logical sources. 
These can be of different types, such as file sources, TCP sources, or generator sources. 
Identical to the NES repl parser, you can optionally define parameters for the physical source. 
You can provide input data for the physical source inline (via the `ATTACH INLINE` statement directly following the physical source definition), or using a file that lies in `nes-systests/testdata/` (via the `ATTACH FILE [path]` statement directly following the physical source definition).
For both methods, whitespace in the tuples is not trimmed.

Examples:
```sql
# A plain file source with inline data 
CREATE PHYSICAL SOURCE FOR input TYPE File;
ATTACH INLINE
1,1.5
2,2.5
3,3.5

# A file source with a non-standard field delimiter and inline data
CREATE PHYSICAL SOURCE FOR input TYPE File SET('|' AS INPUT_FORMATTER.FIELD_DELIMITER);
ATTACH INLINE
1|1.5
2|2.5
3|3.5

# A plain file source with input data provided by a test file
CREATE PHYSICAL SOURCE FOR input TYPE File;
ATTACH FILE testdata.csv

# A generator source with no additional input data because it generates its data automatically.
CREATE PHYSICAL SOURCE FOR input TYPE Generator SET(
       'ONE' as "SOURCE".STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
       1 AS "SOURCE".SEED,
# Avoid using timeouts for the generator sources, it can cause flakey tests. 
#      1000000 AS "SOURCE".MAX_RUNTIME_MS,
# Instead rely on self-terminating sequences
       'SEQUENCE UINT64 0 100 1, SEQUENCE FLOAT64 0 200 1' AS "SOURCE".GENERATOR_SCHEMA
);
```

#### Anonymous Sources

Additionally, a source can be defined inline within a SQL query.
Instead of naming a source, you can create an anonymous source by writing `[TYPE]([OPTIONS])` (cmp. the example below).
The accepted options are mostly the same as when creating a source via a `CREATE SOURCE` statement. 
The only difference is that a schema must be given via the options `SOURCE.SCHEMA` using the `SCHEMA` function.

You cannot use the `ATTACH` statement to pipe a file or inline data into the source. 
To use a file input, use the `SOURCE.FILE_PATH` option. If no absolute path is given, the systest framework assumes
the test data directory of the systest as the root directory.

Example:
```sql
SELECT ID, VALUE, TIMESTAMP
FROM File(
	'small/stream8.csv' AS "SOURCE".FILE_PATH,
	'CSV' AS INPUT_FORMATTER."TYPE",
	SCHEMA(id UINT64, value UINT64, timestamp UINT64) AS "SOURCE"."SCHEMA")
INTO output;
```

#### Query Sources

A query source gives a logical source more rows: the rows of a query, besides those of its physical sources.
The planner expands each query source like a view. The query can read other logical sources and their query sources.
It must return the fields of the logical source, in order. It must not read its own logical source, directly or through
other query sources: the planner rejects such a cycle.

```sql
CREATE LOGICAL SOURCE readings(id UINT64 NOT NULL, value UINT64 NOT NULL, region VARSIZED NOT NULL);
CREATE QUERY SOURCE FOR readings AS SELECT id, "VALUE", 'eu' AS region FROM edge;
```

The query is in the planner's SQL dialect, as the queries of the test cases are. It keeps the names that the test file
writes. In the CLI topology, a query source is an entry `- query: SELECT ... INTO <logical source>` in `physical`
(see `nes-frontend/apps/cli/tests/good/query-sources.yaml`).

### Sinks
Sinks are also defined via SQL statements, can be written over multiple lines, and must be concluded with a semicolon or a trailing empty line.
When creating a sink, the exact expected schema and the type of the sink must be provided.

Examples:
```sql
CREATE SINK output(id UINT64, data FLOAT64) TYPE File;

CREATE SINK output2(id UINT64) TYPE File;

CREATE SINK output3(new_column UINT64) TYPE Checksum;
```

#### Anonymous Sinks
Additionally, sinks can be defined inline within a SQL query. 
Instead of naming the sink, you can create the anonymous sink by writing `[TYPE]([options])` (cmp. example below).
The accepted options are mostly the same as when creating a sink via a `CREATE SINK` statement.
The only difference is that a schema CAN OPTIONALLY be given via the options `SINK.SCHEMA` using the `SCHEMA` function.
If no schema is given, the schema is inferred automatically.
Anonymous sinks are also able to configure the output formatter via `OUTPUT_FORMATTER.*` parameters.

Because the systest framework automatically sets the sink file paths, `File` and `Generator` sinks can be created
without any options. 

Examples: 
```sql

SELECT ID, VALUE, TIMESTAMP
FROM input_source
INTO File();

SELECT ID, VALUE, TIMESTAMP
FROM input_source
INTO File(SCHEMA(ID UINT64, VALUE VARSIZED, TIMESTAMP UINT64) AS "SINK"."SCHEMA", FALSE AS "OUTPUT_FORMATTER".QUOTE_STRINGS);

SELECT ID, VALUE, TIMESTAMP
FROM input_source
INTO Checksum();
```

### Test Cases

The test cases consist of SQL statements executed by NebulaStream, along with the expected results. 
The expected results can either be provided inline (separated from the test query via `----`) or via another SQL statement that is executed by NebulaStream (separated from the test query via `====`).
The provided inline data can be either the expected tabular results, or the expected error code. 

Examples:
```sql
SELECT input.id, input.data 
FROM input
INTO output1
----
1,1.5
2,2.5
3,3.5

SELECT invalid_field 
FROM input 
INTO output;
----
ERROR 2003

SELECT input.id * 1, input.data * 1 
FROM input
INTO output1
====
SELECT input.id / 1, input.data / 1
FROM input
INTO output1; 
```

#### Stored Plans

A test case can run a stored physical plan instead of a query, with its expected results as usual:

```sql
PLAN 'plans/WideJoin.json' INTO Checksum();
----
1 3677
```

The path is relative to the test file. The sink clause after `INTO` is the test's, as for a query. A stored plan is a
query's placed physical plan, with every parameter of its operators (e.g. a join's `page_size`), so a test can run a
plan with one operator's parameter changed by hand. To make one, run the test file with its query and
`--dump-plans <directory>`: systest writes the plan of each query there, as `<query id>.json`. The CLI writes one with
`nes-cli dump --physical <file>`. Change the parameter in each operator that has a copy of the state: a join's state
is in its probe and in both builds, and the worker rejects copies that differ.

A plan names its physical sources by their logical source and position, so it holds across runs. Its workers and their
data addresses are those of the topology it was planned for. `nes-systests/plan/StoredPlan.test` is an example.

#### EXPLAIN Result Matching

An `EXPLAIN` test can compare the complete normalized plan verbatim:

```sql
EXPLAIN (LOGICAL) FORMAT TEXT
SELECT id FROM input INTO File();
----
== Initial Logical Plan ==
SINK(FILE)
  PROJECTION(fields: [ID])
    SOURCE(INPUT)
==END==
```

Without regex tags, expected and actual output must have the same lines in the same order. Trailing whitespace and empty lines are ignored.

Alternatively, the expected block can contain positive and negative regex assertions. Each assertion uses `std::regex_search` against the complete normalized EXPLAIN output:

```sql
EXPLAIN (OPTIMIZED) FORMAT TEXT
SELECT id FROM input INTO File();
----
<REGEX>PROJECTION\(fields: \[ID\]\)</REGEX>
<!REGEX>TIMESTAMP</!REGEX>
```

`<REGEX>...</REGEX>` requires a match, while `<!REGEX>...</!REGEX>` requires that no match exists. Multiple assertions are evaluated independently.

Assertions can also span multiple lines. The opening and closing tags must then be on separate lines, and the complete body is interpreted as one newline-preserving regex:

```text
<REGEX>
SINK\(FILE\)
[\s\S]*SOURCE\(INPUT\)
</REGEX>
```

Inline assertions must occupy one complete line. A single expected-result block must use either verbatim matching or tagged regex assertions; the two modes cannot be mixed. Empty, nested, mismatched, or unclosed regex tags are rejected.

## Run tests

### Via Plugin

The easiest way to run systest is the CLion Plugin.
When you have installed the plugin and open a systest file (with the ending `.test`), you see green bugs and triangles next to the test queries, and a double triangle next to very first line.
If you click the green arrow next to a test query, that specific test is automatically run, and the results are shown in a window pane below.
Clicking the green bug works similarly, but starts the query in debug mode. In debug mode, the system will pause at all breakpoints.
Alternatively, you can click the double triangle in the first line to run all test queries in the selected file.

### Systest Executable

You can also run the systest via the CMake `systest` executable either in the terminal or via your IDE such as CLion.
The executable can run individual tests, all tests in a given file, or all test files that belong to a defined group.
You can select the test cases and define the behaviour via command line arguments. 
The `-t`/`--testLocations` flag accepts one or more values, each of which can be:
- A specific test with query number: `-t /path/to/test.test:1`
- All tests in a file: `-t /path/to/test.test`
- All `.test` files in a directory (searched recursively): `-t /path/to/directory`
- Multiple locations at once: `-t dir1 dir2 /path/to/test.test`

By default, the systest runner discovers tests in `nes-systests/` (recursively). Passing directories via `-t` replaces that default, so `-t dirA dirB` discovers in `dirA` and `dirB` only.

Tests can also be filtered by group (`-g group1 group2`, `-e excludedGroup`).
Tests can be run with specific configuration settings (`-- --worker.total_memory_in_bytes=81920000`).
Permanent exclusions can be configured via `--disableConfigFile` (defaulting to `${TEST_CONFIGURATION_DIR}/systest-disable.yaml`) and can be ignored per run with `--ignoreDisableConfigFile`. The disable config file understands `exclude_groups` and `disabled_test_files`.
To measure the execution time of tests use the benchmark mode (`-b`).
To send queries to remote workers, use remote mode (`-r` or `--remote`).
The endless mode runs tests in an infinite loop i.e. for regression testing (`--endless`).


To show all currently supported command line arguments, execute the `systest` executable with the `--help` flag.

### Topologies

The systest framework supports configurable multi-worker topologies. By default, it uses the [2-node topology](../../nes-systests/configs/topologies/two-node.yaml).

#### Specifying a Topology

Use the `--clusterConfig` flag to specify a different topology configuration:

```bash
systest --clusterConfig /path/to/config/single-node.yaml
```

#### Topology Configuration Format

Topology files are YAML documents that define the worker network structure and source/sink placement policies.

**Example: Two-Node Topology**

```yaml
workers:
  - host: "sink-node:8080"
    data_address: "sink-node:9090"
    max_operators: 10000
  - host: "source-node:8080"
    data_address: "source-node:9090"
    max_operators: 100
    downstream:
      - "sink-node:8080"

allow_source_placement:
  - "source-node:8080"

allow_sink_placement:
  - "sink-node:8080"
  - "source-node:8080"
```

**Configuration Fields:**

| Field | Description |
|-------|-------------|
| `workers[].host` | Worker gRPC control-plane address and worker identity (format: `hostname:port`) |
| `workers[].data_address` | Worker data-plane address (format: `hostname:port`) |
| `workers[].max_operators` | Maximum concurrent operator slots on this worker (integer or Unlimited) |
| `workers[].downstream` | Optional list of downstream workers for data routing |
| `allow_source_placement` | Workers eligible for source placement (defaults to all workers if omitted) |
| `allow_sink_placement` | Workers eligible for sink placement (defaults to all workers if omitted) |

#### Automatic Source/Sink Placement

To keep tests portable across topologies, the systest framework automatically assigns physical sources and sinks to workers based on the topology configuration.

**Placement Strategy:**
- Sources are placed on workers listed in `allow_source_placement`
- Sinks are placed on workers listed in `allow_sink_placement`

This allows tests to be topology-agnostic and run on both single-node and distributed configurations without modification.

#### Explicit Worker Assignment

Named physical sources and sinks support explicit placement via `SOURCE.HOST` and `SINK.HOST`. Anonymous sources support `SOURCE.HOST`; anonymous sinks use topology-based sink placement, so use a named sink when a sink must be pinned to a specific worker.

**Named Sources and Sinks:**

```sql
CREATE LOGICAL SOURCE nameStream(firstName VARSIZED, lastName VARSIZED);

CREATE PHYSICAL SOURCE FOR nameStream
TYPE File
SET('source-node:8080' AS "SOURCE"."HOST");
ATTACH INLINE
Alice,Smith
Bob,Jones

CREATE SINK firstNameLastNameSink(firstNameLastName VARSIZED)
TYPE File
SET('sink-node:8080' AS "SINK"."HOST");

SELECT CONCAT(firstName, lastName) AS firstNameLastName
FROM nameStream
INTO firstNameLastNameSink;
----
AliceSmith
BobJones
```

**Anonymous Sources with Automatically Placed Anonymous Sinks:**

```sql
SELECT id, value, timestamp
FROM File(
    'small/stream8.csv' AS "SOURCE".FILE_PATH,
    'source-node:8080' AS "SOURCE"."HOST",
    'CSV' AS INPUT_FORMATTER."TYPE",
    SCHEMA(id UINT64, value UINT64, timestamp UINT64) AS "SOURCE"."SCHEMA")
INTO File(
    'CSV' AS "SINK".OUTPUT_FORMAT);
----
1,1,12
1,2,23
1,3,34
1,4,45
1,5,56
```

> [!NOTE]
> Explicit worker assignment overrides the automatic placement strategy. Use this for tests that specifically validate distributed query execution or data routing.

### Remote Tests

By default, systest runs all workers embedded within a single process, using in-memory communication channels for multi-worker topologies. Compared to remote tests with real network overhead, this provides faster test execution and simplified debugging.

#### Running Against Remote Workers

To test against actual distributed workers, use the `--remote` flag. The systest framework will connect to workers at the gRPC addresses specified in the topology configuration.

**Example: Single Remote Worker**

```bash
# Terminal 1: Start a worker
cmake-build-debug/nes-single-node-worker/nes-single-node-worker -- --grpc=localhost:8080 --data_address=localhost:9090

# Terminal 2: Run systest against the remote worker
cmake-build-debug/nes-systests/systest/systest \
    --clusterConfig nes-systests/configs/topologies/single-node.yaml \
    --remote
```

> [!NOTE]
> When using remote mode, ensure:
> - All workers are reachable at the addresses specified in the topology config
> - Workers are started with the correct `--grpc` addresses
> - Network connectivity exists between systest and all workers
> - If using Docker, workers must be in the same network or properly exposed

#### Docker-Based Remote Testing

For complex multi-worker topologies, use Docker Compose to orchestrate the cluster. The [distributed remote test](../../nes-systests/systest/remote-test/distributed.bats) demonstrates this approach:

1. The test generates a `docker-compose.yaml` from the topology configuration
2. Docker Compose starts all workers in containers
3. Systest runs in remote mode against the containerized cluster
4. Cleanup happens automatically after test completion

**Requirements:**
- Enable Docker tests during build: `-DENABLE_DOCKER_TESTS=ON`
- Docker and Docker Compose must be installed
- Sufficient system resources for multiple worker containers
- When configuring inside a development container, mount the repository at
  exactly the same absolute path on the host and in the container. Compose
  communicates with the host Docker daemon and bind-mounts the per-test
  directories directly; paths that exist only inside the development
  container are not visible to that daemon. CMake verifies this arrangement
  by writing a probe file under the build directory and reading it through a
  host-Docker bind mount.

**Example Test Invocation:**

```bash
# Build with Docker support
cmake -B build -DENABLE_DOCKER_TESTS=ON
cmake --build build

# Run Docker-based remote tests
cd build
ctest -R systest-remote-test -V
```

The Docker approach provides the most realistic testing environment for distributed deployments, validating network communication, serialization, and multi-node query execution.

> [!NOTE]
> If you are using a Docker-based development environment, provide access to
> the Docker daemon and preserve the workspace path, for example:
> `docker run -v /var/run/docker.sock:/var/run/docker.sock -v "$(pwd):$(pwd)" -w "$(pwd)" ...`.
> CMake fails configuration when Docker tests are enabled but it cannot confirm
> that the host and container workspace paths match.

> [!NOTE]
> CLion's Docker toolchain mounts the checkout at `/tmp/nebulastream` by default.
> To preserve the host path, add a bind mount for the checkout's parent directory
> to the Docker toolchain configuration. For a checkout at `/path/to/nebulastream`,
> add `-v /path/to:/path/to` to the toolchain's container run options.

Large Docker-based systests also require Docker to access the CMake
`ExternalData_OBJECT_STORES` directory. CMake verifies a same-path bind mount
when one external store is configured. If the store is provided to the
development container as a Docker volume instead, pass its name with
`-DNES_DOCKER_EXTERNAL_DATA_VOLUME=<volume>`. Configuration fails when both
Docker and large tests are enabled but neither route can expose the store.
