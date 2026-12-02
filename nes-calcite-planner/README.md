# nes-calcite-planner (prototype)

Plans a NebulaStream `SELECT` query with Apache Calcite down to placed physical pipelines, returned as a Substrait plan
whose relations carry our `PhysicalOperator`s. NebulaStream calls it in-process through a native library (see "Native
library"). Request and response: `src/main/proto/nes_calcite_planner.proto`.

```
export JAVA_HOME=<graalvm or jdk 21>
mvn package                                    # runs the tests, builds target/nes-calcite-planner.jar
java -jar target/nes-calcite-planner.jar <request.pb>...   # plans saved requests (NativePlanner)
```

## Source layout

`src/main/java/nes/calcite/`, in the order a query passes through:

| Package | What it does |
|---|---|
| `nes.calcite` | `NativeEntryPoints` and `NativePlanner` (the entry points), `Planner` (the steps of planning a query) |
| `nes.calcite.sql` | parsing and validation: our functions and types (`NesFunctions`, `Unsigned`), checks of the SQL text |
| `nes.calcite.logical` | our logical operators: sources, window aggregation, model inference |
| `nes.calcite.rules` | our rules, e.g. the window rewrites (`WindowAggregateRule`, `FilterWindowFunctionTransposeRule`) and `OrFactors` |
| `nes.calcite.metadata` | our metadata (`WindowColumns`: the window columns of each operator's output, as Flink's window properties) |
| `nes.calcite.physical` | placement, physical operators and their rules (e.g. the joins, `JoinRules`), pipelines, memory layouts and the Substrait output |
| `nes.calcite.steps` | the record of each planning step and its graph (`Steps`, `PlanGraph`), for EXPLAIN and the step reports |

### Adding an operator

The planner's phases ask an operator what they need through interfaces, so a new operator implements those of its
role and the phases need no change:

- A logical operator (`nes.calcite.logical`): `NesSource` (a source, placed on its worker), `Pinned` (runs on a
  given worker and costs no capacity), `WindowOperator` (windows over the event time of its inputs), `CarriesWatermarks`
  (its rows have watermarks), `PassesRows` (passes its input's rows and fields on). Its converter rule goes into
  `PhysicalRules.RULES` and implements `ExplainedRule` (the reason in the step "physical operators").
- A physical operator (`NesPhysical`): `NesOperator` (whether it starts a pipeline, how it is copied over a renumbered
  input, its `PhysicalOperator` payload), and where they apply `RowOperator` (keeps its input's fields), `LaidOut`
  (has a layout), `LayoutSource` (dictates the layout of its buffers) and `ChannelEnd` (an end of a network channel).
  The engine builds it from its payload in `nes-calcite/src/SubstraitToPhysicalPlan.cpp`.

## Contract

- The request carries the SQL, the schemas of all sources it may reference with their physical sources, the workers
  and the sink's worker. Names resolve case-insensitively.
- Columns used in `DESCRIPTOR(...)` are typed as `TIMESTAMP(3)` for that query, since TUMBLE/HOP require timestamps.
- Invalid queries fail with `PlanResponse.error`; `unsupported` tells a query we cannot run (yet) from an invalid one,
  `placement_failure` one that the workers cannot run.

## Supported windows

```sql
SELECT window_start, window_end, id, SUM(val) AS s
FROM TABLE(TUMBLE(TABLE s1, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, id

-- HOP(table, DESCRIPTOR(ts), slide, size)
FROM TABLE(HOP(TABLE s1, DESCRIPTOR(ts), INTERVAL '10' SECOND, INTERVAL '1' MINUTE))
```

The aggregation must group by `window_start` and/or `window_end`. The engine computes SUM, COUNT, COUNT(*), MIN, MAX,
AVG and the aggregations of `PlanRequest.functions`; Calcite rewrites DISTINCT and FILTER into those. The planner plans
any other aggregation too (e.g. ARRAY_AGG, WITHIN GROUP), as it plans ASOF joins and types without an engine type
(ARRAY, ROW), so that such a query goes through every step; the engine rejects it. A `WHERE` on non-window columns is
allowed. Window offsets and the deprecated
`GROUP BY TUMBLE(...)` syntax are not supported.

## Joins, subqueries, CTEs

- Windowed joins: `TUMBLE`/`HOP` on both sides with the same window, joined on `l.window_start = r.window_start`
  (inner, left, right, full). The condition is split with Calcite's `JoinInfo`: with at least one `leftField = rightField`
  key it is a hash join on the keys, the rest becomes `residual` (evaluated on every key match, also for outer joins);
  without keys it is a nested-loop join.
- A join side may also be a tumbling windowed aggregation (joined on its `window_start`).
- `IN`/`EXISTS` subqueries, `NOT IN`/`NOT EXISTS` and `LATERAL` are decorrelated by Calcite. Correlated on the window
  (`r.window_start = l.window_start`), they become a windowed join with a per-window deduplication of the subquery
  (`IN`/`EXISTS`) or a left join plus `IS NULL` (`NOT IN`/`NOT EXISTS`, non-null keys).
- CTEs are inlined at every use.

## NebulaStream side

Every query is planned by Calcite: NebulaStream has no optimizer, lowering or pipelining of its own anymore. The
frontend (REPL, CLI, systest) calls the planner in-process and gets the placed pipelines back (see "Physical plans" below).

- A query is written in Calcite's dialect. Our SQL grammar only recognizes it (a query starts with `SELECT`, `WITH`,
  `VALUES`, `TABLE` or `(`) and keeps its text; only the sink clause after `INTO` is ours (a sink name or an anonymous
  sink such as `File(...)`). In the REPL, the prefix `CALCITE` is optional.
- `EXPLAIN [FORMAT TEXT | VERBOSE] <query>` shows the placed pipelines per worker; `VERBOSE` shows the planner's steps
  first.
- `nes-calcite/` (C++) resolves each worker's part of the plan into a self-contained `WorkerPart`: the part's Substrait
  relation, with the source and sink descriptors and the models it reads from the coordinator's catalogs. A worker
  (embedded, or remote with the gRPC request `StartPhysicalQuery`) builds its pipelines from the part alone
  (`nes-calcite-pipelines`) and compiles them.
- Systest plans every test file this way: the queries are written against the sources the file declares.

`nes-calcite/e2e/slt_run.py` runs a sqllogictest file through the REPL and compares every result with SQLite.

## Native library

The build compiles the planner with `native-image --shared` into `libnes-calcite-planner.so` and links it into
`nes-calcite`, so it needs GraalVM. The planner runs in-process, without a JVM. The development image has
GraalVM and Maven and sets `GRAALVM_HOME`, so CI builds and the executable images (`package-docker-images-all`, which
copies the library to `/usr/lib`) always use the native library. Elsewhere:

    GRAALVM_HOME=<graalvm> cmake --preset ...    # or -DNES_CALCITE_GRAALVM_HOME=<graalvm>; mvn must be on the PATH

The build makes the jar and the library (about 3 min and 9 GB RAM; native-image has no incremental mode) whenever the
planner's sources change. `CalcitePlanner.cpp` creates one GraalVM isolate per process and calls `nes_calcite_plan`
(serialized `PlanRequest` in, `PlanResponse` out, see `NativeEntryPoints.java`); errors arrive in `PlanResponse.error`.

Two parts of Calcite compile generated Java code at runtime (Janino), which a native image cannot do. The planner
therefore uses `CachingMetadataHandlerProvider` for metadata (Calcite's `ProxyingMetadataHandlerProvider` plus the
per-query cache of the generated handlers; without the cache, reordering a 60-table join took 40 s instead of 5 s) and
`InterpretingRexExecutor` (Calcite's `RexInterpreter`) for constant folding, on the JVM as well; both produce
byte-identical plans to Calcite's defaults on the recorded requests. What the image may reflect on is listed under `src/main/resources/META-INF/native-image/`:
- `nes/nes-calcite-planner/`: recorded by the tracing agent while planning those requests:

      NES_CALCITE_DUMP_REQUESTS=DIR <run queries, e.g. systest --plan-only>   # saves each request
      $GRAALVM/bin/java -agentlib:native-image-agent=config-output-dir=CONFIG -cp target/nes-calcite-planner.jar \
          nes.calcite.NativePlanner DIR/*.pb

  `NativePlanner <request.pb>...` prints the plan or error per request; run it on the JVM and as a native executable
  (`native-image -cp target/nes-calcite-planner.jar nes.calcite.NativePlanner`) to compare the two.
- `nes/calcite-metadata-handlers/`, `nes/protobuf-messages/`, `nes/calcite-reflective/` and `nes/nes-resources/`: whole
  families of classes and our resource files,
  written by `native/registrations.py`, because which of them a query reaches depends on its operators and size, and
  tracing missed some.

## Anonymous sources

A query can read a source that is not in the catalog with a table function per source type, as DuckDB's `read_csv`:

```sql
SELECT id, val
FROM TABLE(FILE(
    schema => 'id UINT64 NOT NULL, val INT32',
    file_path => 'data.csv',
    format => 'CSV',
    format_field_delimiter => ';'))
```

- `schema` (required): the fields as in `CREATE LOGICAL SOURCE` (`name TYPE [NOT NULL]`, quoted names keep their case).
- `host`: the worker that runs the source. `format`: the input formatter type; `format_<option>`: its options.
- Every option of the source type under its name (e.g. `file_path` for `FILE`, `generator_schema` for `GENERATOR`).

The request lists the registered source types and their options (`PlanRequest.source_types`, `format_options`), so
Calcite checks the argument names; the engine checks the values. `AnonymousSources.java` turns the call into an
`AnonymousSource` payload, which becomes our anonymous source operator. Not yet in physical plans.

## Unsigned integers

`UINT8`..`UINT64` are Calcite's `UTINYINT`..`UBIGINT` and, in Substrait, the user-defined types `u8`..`u64` of
`extension:io.substrait:unsigned_integers`, which declares their arithmetic and sum/min/max; `nes_unsigned_integers.yaml`
adds comparisons and modulus (see `Unsigned.java`). What a mix of signed and unsigned values means differs between
systems, so it fails: an operation takes unsigned operands of one type (a narrower unsigned operand is widened, a
non-negative integer literal is cast to the unsigned type), and a cast to or from an unsigned type must keep every value
(e.g. `UINT32` to `BIGINT`). Like all our integer arithmetic, unsigned arithmetic wraps on overflow.

## Physical plans

Calcite plans down to our pipelines, and the engine neither optimizes, lowers nor pipelines the query: it only compiles
the pipelines.

- `NesPhysical.java`: one Calcite node per engine operator, in the convention `NES`: `Source`, `Scan`, `Selection`,
  `Map`, `Emit`, `Sink`. The field names of each node's row type are the engine's physical field names.
  - A `Source` and a `Sink` are the engine's sources and sinks, configured by descriptors. Besides those of the catalog
    and the query's sink, the planner makes the ends of its channels as anonymous ones, as NebulaStream's placement
    does (`Channels`): a `Network` sink and source between two workers, a `Handoff` sink and an `Async` source within an
    async stage. Their options (e.g. `channel`, `bind`, `data_endpoint`, the queue settings) come from the request:
    `Worker.data_address` and `PlanRequest.network`.
  - A `Map` computes one value into one field, which it appends to the row.
  - A pipeline starts at a `Scan` (or is a `Source` or a `Sink`) and ends at an `Emit`. Only an `Emit` drops or
    reorders fields: it writes the given fields in the given order.
  - A `Scan` after a `Source` parses the source's raw data, or reads a channel's native buffers. An `Emit` followed by a `Scan` (a buffer written and read
    again) is only for a result that several pipelines share; there is none yet.
  - Two helpers are not engine operators: `Retain` (a projection: keep these fields) and `UnionAll` (UNION ALL, or a
    logical source with several physical sources).
  - Converter rules turn Calcite's logical operators into these; Calcite's `VolcanoPlanner` chooses among them. A
    projection becomes a `Map` per computed value and a `Retain`.
- `Pipelines.finish` resolves the helpers: the operators above a `UnionAll` are copied into each of its inputs, up to the
  pipeline's `Emit`, so every input is a pipeline of its own that writes into the next one (e.g. the sink); a `Retain`
  becomes part of that `Emit`, and the field references in between are renumbered.
- `NesConverterProvider` writes each node as a Substrait extension relation with a `PhysicalOperator` payload: its output
  schema, its pipeline, and what the engine needs to build it (e.g. a source's origin id).
- `nes-calcite/src/SubstraitToPhysicalPlan.cpp` builds the pipelines from the payloads, with the worker's buffer size;
  `QueryCompiler::compileQuery(PhysicalQuery)` compiles them.
- `docs/planner-steps.html` shows every planner step as a graph, and the plan after each rule of the rule-based steps
  (`PlanRequest.detailed_steps`, see `Steps` and `PlanGraph`). Regenerate it with `docs/tools/generate_steps.sh <java>`
  after `mvn package`. Its queries are also a systest, `nes-systests/calcite/PlannerExamples.test`.
- `docs/tools/generate_systest_steps.sh <systest binary> <out directory> [java]` shows the same for every systest query:
  it runs the systests with `--plan-only` (each query is planned, none runs) and `NES_CALCITE_DUMP_REQUESTS` (each request
  to the planner is saved under its query id), plans
  the saved requests again with detailed steps, and writes one page per test file and an index.

### Windows

A windowed aggregation (TUMBLE or HOP over event time) becomes three operators:

- `WatermarkAssigner`: `Pipelines.finish` puts it directly after the pipeline's `Scan`, below Selections and Maps,
  unless a Map computes the time field.
- `WindowBuild`: ends the pipeline and adds each row to the window's state.
- `WindowProbe`: starts the next pipeline and emits a row per closed window and key.

The builds and the probe of one window share its state (`WindowState`, in the engine one operator handler). Under a
union, each branch has its own build, and the probe reads all of them. The probe produces the engine's result types
(an unsigned COUNT, a 64-bit SUM, a DOUBLE AVG). A Map per result casts it to Calcite's type.

Not yet: GLOBAL windows (finite inputs) and joins.

### Placement

With `PlanRequest.topology` (the REPL sends its worker catalog), the plan is placed before it becomes physical
operators, as our own optimizer places logical operators:

1. `NesLogical.expandSources`, the first step after the conversion from SQL: each logical source becomes a scan of each
   physical source (a UNION ALL of several). All later steps see the physical sources; filters and projections go below
   these unions, so that each source's rows shrink where it runs.
   `Watermarks.assign` then puts the watermark assigner of each window input directly after its sources, so that it is
   the first operator after the source.
2. `Placement.java` puts each logical operator on one worker with an integer linear program (ojAlgo, pure Java):
   - `x[o][w] = 1` if operator `o` runs on worker `w`. Each operator runs on exactly one worker.
   - A physical source runs on its worker, and the sink on the sink's worker. A watermark assigner runs on the worker of
     its source.
   - A worker runs at most `max_operators` operators. Sources, their watermark assigners and the sink cost no capacity.
   - An operator sends its rows only to its own worker or to a worker downstream of it.
   - Objective: each cut (an operator whose consumer runs on another worker) costs a fixed amount plus the bytes it
     sends, as Calcite estimates them, times the hops between the workers.
3. The plan is cut into one part per worker and cut. The rows go over the network along the shortest path. A worker in
   between only forwards them (a `Network` source into a `Network` sink).
4. All parts become physical operators and pipelines together (one Volcano run over `NesLogical.Parts`). A part ends in
   the query's `Sink` or in a channel's `Sink`. On the receiving worker, a `Scan` reads the channel's `Source`.

Operators that the engine builds together are one logical operator during placement: a window (build and probe) or a
source (and its parser). Placement therefore needs no rules for them. A pipeline only ends at a cut where the solver
chose one.

Rows keep their origins, sequence numbers and watermarks over the network. A channel's `Source` has the origins of its
channel's `Sink`, so a window behind a cut waits for the watermarks of the original sources.

A placed plan has one Substrait root per part. Each operator carries its worker's host. Pipeline ids and origin ids are
unique in the full plan, because a worker builds all its parts as one plan (`toPipelines(plan, context, worker, ...)`).
`QueryManager::start(PlacedPhysicalQuery)` starts the part of each worker.

A network channel needs the data address of each worker on it. The REPL's own worker has none unless `--data_address`
sets it, and that flag applies to every embedded worker. A demo therefore uses workers from `CREATE WORKER ... AS DATA`.

Not yet: joins, operator costs (CPU) for the placement, and statistics for better byte estimates.

### Operator parameters

The parameters of single operators (e.g. the number of buckets of a window's hash map, its page size, the slice cache,
a hash join's bloom filter) are part of the physical plan, not of the worker's configuration. Each kind of operator
declares them as a config schema with defaults and validation (`OperatorConfiguration` in `nes-query-compiler`:
`window_aggregation`, `window_join`). The optimizer's configuration sets them for a query
(`optimizer.operators.<operator>.<option>`, e.g. `optimizer.operators.window_join.page_size`). The C++ side sends every
option with its value (`PlanRequest.operator_options`), and the planner writes them into each window and join state of
the plan (`Window.options`, `Join.options`). The worker reads them from there and validates them against the same schema,
so a plan behaves the same on every worker, and a plan's values can be changed by hand.

### Stored plans

A placed physical plan can be written to a file and run again without the planner, e.g. after changing a parameter of
one operator by hand. The file is a `StoredPlan` (proto) as JSON: the query, its sink clause and the Substrait plan with
our operators. `nes-cli dump --physical <file>` writes it, `nes-cli start --physical <file>` runs it; systest writes one
per query with `--dump-plans <directory>` and runs one with `PLAN '<file>' INTO <sink>`.

Running a stored plan binds it to the catalogs of the run (`Calcite::bindStoredPlan`). Catalog ids differ between runs,
so a physical source is bound by its logical source and its position among the physical sources of that logical source
(sorted by id), which the plan carries besides the id. The plan's workers, data addresses and sink worker stay as
planned. A window's or join's state is in each of its operators (the builds and the probe), and the worker rejects copies
whose options differ.

### Memory layouts

After pipelining, `Layouts.assign` gives each edge between pipelines a layout (`Layout` in the proto). An edge is all
operators whose buffers must agree: a `Scan` and the `Emit`s or the source it reads, a `Sink` and the `Emit`s that write
into it, and the two ends of a channel. The `Emit`s, `Scan`s and `Sink`s of an edge
carry its layout; EXPLAIN shows it (e.g. `layout=[CSV]`, `layout=[ROW(ID, VAL)]`).

- A source fixes its edge to its format (`PhysicalSource.format`), and the sink to its format (`PlanRequest.sink_format`).
  Each has one layout; a native sink (e.g. Void) takes rows.
- Every other edge gets the layout of `PlanRequest.layout_policy` (`optimizer.memory_layout`: `ROW` or `COLUMNAR`).

A layout describes the buffers, not only a kind: `Native` lists groups of fields in buffer order, each stored as rows or
as columns; `Format` names a source's or sink's format. The engine supports one row group or column groups so far. The
state of windows and joins keeps its own layout inside the operators. A `Network` sink sends only a buffer's rows for the
row layout and the whole buffer for any other (its `whole_buffers` option).
