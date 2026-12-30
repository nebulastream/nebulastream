---
title: "API Concepts"
weight: 40
---

# NebulaStream Query API Guide

NebulaStream provides stream processing through a declarative, SQL-like query language.
This guide explains core concepts and how to create queries.

The fundamental data flow is simple:
1.  **Sources** ingest data into the system.
2.  **Operators** process and transform data in-flight.
3.  **Sinks** emit results to external systems (databases, files) or to the console.

Let's start with key terminology.

---

### Core Concepts Glossary

| Term                   | Description                                                                                 | Usage                                                                                                                         |
|:-----------------------|:--------------------------------------------------------------------------------------------|:------------------------------------------------------------------------------------------------------------------------------|
| **Stream**             | Unbounded sequence of data records (tuples).                                                | `FROM`, `INTO`                                                                                                                |
| **Tuple**              | A single record or event in a stream, composed of one or more fields.                       | Internal                                                                                                                      |
| **Schema**             | Logical structure of a tuple, defining its fields and their data types.                     | [See Sources](#data-sources-logical-and-physical)                                                                             |
| **Field**              | Atomic unit of data within a tuple, defined by a name and a data type.                      | Internal                                                                                                                      |
| **Data Type**          | Specifies how to interpret a field's data and which operations are valid.                   | `INT8`, `UINT8`, `INT16`, `UINT16`, `INT32`, `UINT32`, `INT64`, `UINT64`, `FLOAT32`, `FLOAT64`, `CHAR`, `BOOLEAN`, `VARSIZED` |
| **Source**             | Connector that **ingests** external data, creating a stream.                                | `FROM`, [See Sources](#data-sources-logical-and-physical)                                                                     |
| **Input Formatter**    | Decodes raw data from a source into internal tuple format.                                  | [See Input Formatters](#input-formatters)                                                                                     |
| **Value Deserializer** | Deserializes textual values into their binary representation.                               | [See Value Deserializers](#value-deserializers)                                                                               |
| **Operator**           | Transforms a stream of tuples (e.g., filtering, aggregating).                               | `SELECT`, `WHERE`, `GROUP BY`, `JOIN`, [See Operators](#operators)                                                            |
| **Function**           | Operation applied to one or more fields (or input functions) within an operator.            | `SUM`, `AVG`, `+`, `-`, `CONCAT`, [See Functions](#functions)                                                                 |
| **Window**             | Partition an unbounded stream into finite chunks for stateful operations like aggregations. | `WINDOW (TUMBLING\|SLIDING) (timestamp, [duration][unit])`                                                                    |
| **Output Formatter**   | Encodes tuples into a specific format to prepare for a sink.                                | [See Output Formatters](#output-formatters)                                                                                   |
| **Value Serializer**   | Serializes binary values into their textual representation.                                 | [See Value Serializers](#value-serializers)                                                                                   |
| **Sink**               | Connector that **exports** query results out of NebulaStream.                               | `INTO`, [See Sinks](#data-sinks-defining-the-output)                                                                          |

---

### A Complete Query Example

Queries can be submitted as YAML specifications or SQL statements. Below is a complete example from the Linear Road Benchmark, which we'll break down section by section.

```yaml
query: |
  SELECT start, end, highway, direction, positionDiv5280, AVG(speed) AS avgSpeed
  FROM (SELECT creationTS, highway, direction, position / 5280 AS positionDiv5280, speed FROM lrb)
  GROUP BY (highway, direction, positionDiv5280)
  WINDOW SLIDING(creationTS, SIZE 5 MINUTES, ADVANCE BY 1 SEC)
  HAVING avgSpeed < 40
  INTO csv_sink;

sinks:
  - name: csv_sink
    worker: 'worker-1'
    schema:
      - name: start
        type: UINT64
      - name: end
        type: UINT64
      - name: highway
        type: INT16
      - name: direction
        type: INT16
      - name: positionDiv5280
        type: INT32
      - name: avgSpeed
        type: FLOAT64
    type: File
    config:
      file_path: "<path>"
      append: false
    parser_config:
      type: CSV
      quote_strings: false

logical:
  - name: lrb
    schema:
      - name: creationTS
        type: UINT64
      - name: vehicle
        type: INT16
      - name: speed
        type: FLOAT32
      - name: highway
        type: INT16
      - name: lane
        type: INT16
      - name: direction
        type: INT16
      - name: position
        type: INT32

physical:
  - logical: lrb
    type: TCP
    worker: 'worker-1'
    parser_config:
      type: CSV
      tuple_delimiter: "\n"
      field_delimiter: ","
    source_config:
      socket_host: localhost
      socket_port: 50501
      flush_interval_ms: 100
      connect_timeout_ms: 60000
  - logical: lrb
    worker: 'worker-1'
    type: File
    parser_config:
      type: JSON
    source_config:
      file_path: lrb.json
workers:
  - name: 'worker-1'
    host: localhost:8080
    data_address: localhost:9090
```
This YAML can be sent to `nes-cli` to register or run the query.

Here's the equivalent SQL syntax:

```sql
CREATE WORKER "worker-1" SET ('localhost:8080' AS HOST, 'localhost:9090' AS DATA);
CREATE LOGICAL SOURCE lrb(
  creationTS UINT64,
  vehicle INT16,
  speed FLOAT32,
  highway INT16,
  lane INT16,
  direction INT16,
  position INT32
);

CREATE PHYSICAL SOURCE FOR lrb TYPE TCP SET(
  'worker-1' AS SOURCE.WORKER,
  'localhost' as TCP_SOURCE.SOCKET_HOST,
  50501 as TCP_SOURCE.SOCKET_PORT,
  100 as TCP_SOURCE.FLUSH_INTERVAL_MS,
  60000 as TCP_SOURCE.CONNECT_TIMEOUT_MS,
  'CSV' as INPUT_FORMATTER."TYPE",
  '\n' as CSV_INPUT_FORMATTER.TUPLE_DELIMITER,
  ',' as CSV_INPUT_FORMATTER.FIELD_DELIMITER
);

CREATE PHYSICAL SOURCE FOR lrb TYPE File SET(
  'worker-1' AS SOURCE.WORKER,
  'lrb.json' as FILE_SOURCE.FILE_PATH,
  'JSON' as INPUT_FORMATTER."TYPE"
);

CREATE SINK csv_sink(
  start UINT64 NOT NULL,
  end UINT64 NOT NULL,
  highway INT16,
  direction INT16,
  positionDiv5280 INT32,
  avgSpeed FLOAT64
) TYPE File SET(
  'worker-1' AS SINK.WORKER,
  '<path>' as FILE_SINK.FILE_PATH,
  'CSV' as OUTPUT_FORMATTER."TYPE",
  FALSE as FILE_SINK.APPEND,
  FALSE as CSV_OUTPUT_FORMATTER.QUOTE_STRINGS
);

SELECT start, end, highway, direction, positionDiv5280, AVG(speed) AS avgSpeed
FROM (SELECT creationTS, highway, direction, position / 5280 AS positionDiv5280, speed FROM lrb)
GROUP BY (highway, direction, positionDiv5280)
WINDOW SLIDING(creationTS, SIZE 5 MINUTES, ADVANCE BY 1 SEC)
HAVING avgSpeed < 40
INTO csv_sink;
```
---

### Anatomy of a Query

#### Data Sources: Logical and Physical

NebulaStream separates **logical** and **physical** sources to provide flexible data ingestion.

##### Logical Sources

A logical source is like a **table definition** in a traditional database.
It provides an abstract description of a data stream with a `name` and `schema`.

-   The `name` references the stream in your query's `FROM` clause.
-   The `schema` defines the structure of data records (tuples), listing each field's name and data type.

Operators automatically infer their schemas from the source, so you only define it once.
Incoming data must strictly match this schema, including field order.
Any mismatch terminates the query.

Here is the logical source definition from our example:
```sql
CREATE LOGICAL SOURCE lrb(
  creationTS UINT64,
  vehicle INT16,
  speed FLOAT32,
  highway INT16,
  lane INT16,
  direction INT16,
  position INT32
);
```
This defines the `lrb` source used in the query's `FROM` clause.
The schema specifies seven fields per record.
Multiple logical sources can be defined and combined with `JOIN` or `UNION`.

##### Physical Sources

A physical source specifies **how** and **where** to ingest data for a logical source.
Each logical source can have multiple physical sources, allowing a single stream to aggregate data from heterogeneous endpoints.

Supported physical source types:
- `File`
- `TCP`
- `MQTT` — Source MQTT documentation coming soon.
- `Generator` — Source Generator documentation coming soon.
- `Process`

In our example, we define two physical sources that both feed the `lrb` logical source:
```sql
CREATE PHYSICAL SOURCE FOR lrb TYPE TCP SET(
  'worker-1' AS SOURCE.WORKER,
  'localhost' as TCP_SOURCE.SOCKET_HOST,
  50501 as TCP_SOURCE.SOCKET_PORT,
  100 as TCP_SOURCE.FLUSH_INTERVAL_MS,
  60000 as TCP_SOURCE.CONNECT_TIMEOUT_MS,
  'CSV' as INPUT_FORMATTER."TYPE",
  '\n' as CSV_INPUT_FORMATTER.TUPLE_DELIMITER,
  ',' as CSV_INPUT_FORMATTER.FIELD_DELIMITER
);

CREATE PHYSICAL SOURCE FOR lrb TYPE File SET(
  'worker-1' AS SOURCE.WORKER,
  'lrb.json' as FILE_SOURCE.FILE_PATH,
  'JSON' as INPUT_FORMATTER."TYPE"
);
```
As you can see, one source reads CSV-formatted data from a TCP socket, while the other reads JSON-formatted data from a file.
Both produce tuples that conform to the `lrb` schema.

The CSV file might look like this:
```
creationTS,vehicle,speed,highway,lane,direction,position
1234567890,101,65.5,1,2,0,15840
1234567891,102,70.2,1,3,0,21120
1234567892,103,55.8,2,1,1,10560
1234567893,101,68.3,1,2,0,16896
```

Each physical source requires configuration for:
- General source settings, such as the worker name, via `SOURCE.*` parameters.
- Connector-specific settings via qualifiers such as `FILE_SOURCE.*` or `TCP_SOURCE.*`.
- The data's input format (e.g., `CSV` or `JSON`) via `INPUT_FORMATTER."TYPE"`, with formatter-specific options such as delimiters under `CSV_INPUT_FORMATTER.*`.

The query itself remains completely decoupled from these physical details.
You can add, remove, or change physical sources without touching the query logic.

To ingest the output of a periodically executed shell command, use a `Process` source. The command
is passed to `/bin/bash -c`, so pipelines, redirections, shell expansion, and tools such as `jq` are
supported. Only standard output is ingested; standard error remains available for diagnostics.

```sql
CREATE LOGICAL SOURCE metrics(
  name VARSIZED,
  kb UINT64
);

CREATE PHYSICAL SOURCE FOR metrics TYPE Process SET(
  'localhost:8080' AS "SOURCE"."HOST",
  'grep -E "^(Rss|Pss):" "/proc/$pid/smaps_rollup" | tr -s " :" "," | cut -d, -f1,2' AS PROCESS_SOURCE.COMMAND,
  1000 AS PROCESS_SOURCE.REFRESH_INTERVAL_MS,
  100 AS PROCESS_SOURCE.FLUSH_INTERVAL_MS,
  'CSV' AS INPUT_FORMATTER."TYPE"
);
```

`REFRESH_INTERVAL_MS` controls how often the command starts. Invocations never overlap; if a command
runs longer than the refresh interval, the next invocation starts after it exits. An invocation ends
when its shell exits: the source sends `SIGTERM` to programs that the command left running in the
background, and `SIGKILL` 250 ms later. `FLUSH_INTERVAL_MS`
limits how long a partially filled tuple buffer is retained after the first output byte arrives.
`IMPLICIT_MESSAGE_DELIMITER` (default `'\n'`) is appended to the output of an invocation that does not
already end with it, so that the last record of one invocation does not join the first record of the
next. Set it to the tuple delimiter of the input formatter, or to `''` to ingest the raw output.
By default, an invocation that exits with a non-zero status does not stop the source, and the next
invocation starts as usual. Set `FAIL_ON_ERROR` to `true` to fail the source instead.
Each invocation also receives the following exported environment variables:

- `PID`, `pid`, and `WORKER_PID`: the PID of the NebulaStream worker process
- `SOURCE_ID`: the physical source ID
- `INVOCATION`: a one-based invocation counter
- `TIMESTAMP_MS`: the invocation time as Unix epoch milliseconds

---

#### Data Sinks: Defining the Output

Sinks represent the destination for query results.
Currently, a query must have exactly one sink.

```sql
CREATE SINK csv_sink(
  start UINT64 NOT NULL,
  end UINT64 NOT NULL,
  highway INT16,
  direction INT16,
  positionDiv5280 INT32,
  avgSpeed FLOAT64
) TYPE File SET(
  'worker-1' AS SINK.WORKER,
  '<path>' as FILE_SINK.FILE_PATH,
  'CSV' as OUTPUT_FORMATTER."TYPE",
  FALSE as FILE_SINK.APPEND
);
```
The sink name (`csv_sink`) must match the name used in the query's `INTO` clause.

Available sink types include:
- `File`: Writes results to a file, either overwriting or appending.
- `Print`: Writes results to standard output (stdout).
- `Void` — Sink Void documentation coming soon.
- `MQTT` — Sink MQTT documentation coming soon.
- `Kafka` — Sink Kafka documentation coming soon.

The `SET` clause specifies the output details.
For a `File` sink, this includes the file path and the data format for the output.

Use `SOURCE.WORKER` and `SINK.WORKER` to select a worker by its exact registered name.
For example, `CREATE WORKER "Edge-1.example.org"` uses double quotes because the name contains punctuation.
Refer to that worker with `'Edge-1.example.org' AS SOURCE.WORKER` or `SHOW WORKERS WHERE NAME = 'Edge-1.example.org'`.
An unquoted worker name also keeps its case. Use `'EDGE'` to select `EDGE` and `'edge'` to select `edge`.
`CREATE WORKER` requires a unique `DATA` address for each worker.
All workers in a deployment use the same mode.
In remote mode, set `HOST` to the worker's gRPC address.
In embedded mode, omit `HOST` because the coordinator calls the worker directly.

- General sink settings, such as the worker name, can be configured via `SINK.*` parameters; sink-specific options use qualifiers such as `FILE_SINK.*`.
- Every sink must select the format of its result tuples via `OUTPUT_FORMATTER."TYPE"`, with formatter-specific options under qualifiers such as `CSV_OUTPUT_FORMATTER.*`.
  Use `NATIVE` for a sink that does not write the tuples, such as `Void`.
- An option may omit its qualifier if its name is unambiguous, except for the formatter type (`INPUT_FORMATTER."TYPE"` / `OUTPUT_FORMATTER."TYPE"`), which must always be qualified.
---
## Input Formatters
Tuples can arrive in a variety of formats.
We distinguish two broad categories:
- Text-based formats (JSON, CSV, XML, YAML, etc.)
- Binary formats (Avro, Parquet, Protobuf, etc.)

Input formatters convert byte streams from source connectors into the native in-memory representation used by query-compiled operators.
The format is selected via `INPUT_FORMATTER."TYPE"` in each physical source.
Formatter-specific options use qualifiers such as `CSV_INPUT_FORMATTER.*`:
```sql
CREATE PHYSICAL SOURCE FOR source_name TYPE TCP SET(
  'CSV' as INPUT_FORMATTER."TYPE",
  '\n' as CSV_INPUT_FORMATTER.TUPLE_DELIMITER,
  ',' as CSV_INPUT_FORMATTER.FIELD_DELIMITER,
  ...
);
```

Currently, NebulaStream supports CSV and JSON input formats.

---
## Value Deserializers
Value Deserializers convert textual values that arrive with the incoming records into binary values.
Thus, they are part of the input-formatting routine and handle the deserialization of the actual values, which were located by the
input formatter.
The data type of a field determines its default deserializer type, which the user may override per field. For each deserializer type,
a separate deserializer for nullable fields is implemented.

The system comes with the `(Nullable)Default<Typename>ValueDeserializer` implementations for every data type, which use `std::from_chars`.
Value Deserializers can be configured with the flags `quoted` and `hasTrailingSpaces`, which need to be set by the `RawBufferIndex` during the construction of the Value Deserializer.

Further Value Deserializer implementations, for example using third party parser libraries, may be added as plugin.
Note, that each new deserializer implementations requires a separate "Nullable" variant.

The used Value Deserializer implementation of a specific field can be adjusted with the `VALUE_DESERIALIZERS` parameter of the input formatter by providing a comma-separated list of <Field-Name>:<Deserializer-Key> entries.
Fields that the user did not configure keep the default deserializer of their data type.
Configuring the deserializer per field (instead of per data type) allows two fields of the same data type to arrive in different external representations, for example one timestamp in Unix seconds and another one in Unix milliseconds:
```sql
CREATE PHYSICAL SOURCE FOR source_name TYPE TCP SET(
'CSV' as INPUT_FORMATTER."TYPE",
'event_time:RFC3339ToEpochMilliseconds,ingest_time:UnixMilliseconds' as CSV_INPUT_FORMATTER.VALUE_DESERIALIZERS,
...
);
```
---
## Output Formatters
The output formatter component converts records with values in our native in-memory format into the desired output format of a sink.
Every sink must select the format of its result tuples via `OUTPUT_FORMATTER."TYPE"`.
Use `NATIVE` for a sink that does not write the tuples, such as `Void`.

Out-of-the-box available output formats are:
- CSV
- JSON

Some output formats may be configurable via parameters. For instance, the bool parameter `QUOTE_STRINGS` controls how the CSVOutputFormatter
represents strings.
Formatter-specific parameters use namespaces such as `CSV_OUTPUT_FORMATTER.*` in each sink:
```sql
CREATE SINK sink_name TYPE FILE SET(
       'CSV' as OUTPUT_FORMATTER."TYPE",
       TRUE as CSV_OUTPUT_FORMATTER.QUOTE_STRINGS,
       ...
);
```

---
## Identifiers and Quotation Marks

Identifiers are the names of SQL objects, including sources, sinks, fields, aliases, and configuration keys. Simple identifiers can be written without quotes. Double quotes allow identifiers to contain spaces or preserve their exact spelling:

```sql
SELECT "event type" AS "Event Type" FROM "input stream" INTO sink;
```

Double-quoted text refers to an identifier, while single-quoted text represents a string value:

```sql
SELECT "status" AS field_value, 'status' AS literal_value FROM stream INTO sink;
```

Here, `"status"` refers to a field named `status`, whereas `'status'` is the literal string `status`.

---
## Value Serializers
Value Serializers convert binary values into their textual representations within textual formats like CSV or JSON.
Thus, they are part of the output-formatting routine and handle the serialization of the actual values while the output formatter handles the remaining symbols like delimiting characters.
Unlike the Value Deserializers, Value Serializers do not need to differentiate between nullable and non-nullable fields, as null-values will be detected and written by the output formatter.

The system comes with the `Default<Typename>ValueSerializer` implementations, as well as JSONCHARValueSerializer and JSONVARSIZEDValueSerializer for json-escaped strings and chars.
The default implementations use `std::to_string` for int - string conversions and `fmt::format`, which utilizes the Dragonbox algorithm, for float - string conversions.
Value Serializers can currently be configured with the `quoted` flag, which needs to be set by the output formatter that calls the Value Serializer.

Further Value Serializer implementations, for example using third party parser libraries, may be added as plugin.

The used Value Serializer implementation of a specific field can be adjusted with the `VALUE_SERIALIZERS` parameter of the output formatter by providing a comma-separated list of <Field-Name>:<Serializer-Key> entries.
Fields that the user did not configure keep the default serializer of their data type.
Configuring the serializer per field (instead of per data type) allows two fields of the same data type to leave the system in different external representations:
```sql
CREATE SINK sink_name TYPE FILE SET(
       'CSV' as OUTPUT_FORMATTER."TYPE",
       'event_time:EpochMillisecondsToRFC3339,ingest_time:UnixMilliseconds' as CSV_OUTPUT_FORMATTER.VALUE_SERIALIZERS,
       ...
);
```
---
## Data Types
In NebulaStream, each field is associated with exactly one data type.
This data type specifies the physical memory layout and valid operations on the field.

Supported data types:
- `INT8`
- `UINT8`
- `INT16`
- `UINT16`
- `INT32`
- `UINT32`
- `INT64`
- `UINT64`
- `FLOAT32`
- `FLOAT64`
- `CHAR`
- `BOOLEAN`
- `VARSIZED`

These types match primitive C++ data types.
The numeric suffix denotes the bit width.
`VARSIZED` supports arbitrary-length data like strings.
For output types of arithmetical operations, we stick to the C++ standard, c.f.[Integer Promotions](https://en.cppreference.com/w/cpp/language/implicit_conversion.html#Integer_promotions) and [Conversion Ranks](https://en.cppreference.com/w/cpp/language/usual_arithmetic_conversions.html#Integer_conversion_rank).

### Numeric literals

Numeric constants can be written directly in query expressions:

```sql
SELECT speed * 3.6 AS speed_m_sec FROM s INTO sink
SELECT * FROM s WHERE count >= 10 AND delta > -5 INTO sink
```

NebulaStream infers a raw numeric literal's data type from its value:
- Integer literals without a leading minus sign use the smallest unsigned integer type that can represent the value: `UINT8`, `UINT16`, `UINT32`, or `UINT64`.
- Negative integer literals use the smallest signed integer type that can represent the value: `INT8`, `INT16`, `INT32`, or `INT64`.
- Floating-point literals, including fractional and exponent notation such as `0.1`, `42.0`, `.5`, and `1E3`, use `FLOAT64`.

Use an explicit type constructor when a query depends on an exact literal type:

```sql
SELECT UINT64(1) AS id, FLOAT32(3.6) AS scale FROM s INTO sink
```

### String and boolean literals

String and boolean constants can also be written directly in query expressions:

```sql
SELECT 'hello' AS message, TRUE AS enabled FROM s INTO sink
SELECT * FROM s WHERE status == 'completed' AND enabled == false INTO sink
```

Raw string literals infer `VARSIZED`, including numeric-looking strings such as `'123'`. Raw `TRUE` and `FALSE` literals infer `BOOLEAN`; lowercase `true` and `false` are also supported. Explicit constructors remain available when desired:

```sql
SELECT VARSIZED('hello') AS message, BOOLEAN(TRUE) AS enabled FROM s INTO sink
```

---

## Operators

An operator consumes an input stream and produces an output stream.
We differentiate between **stateless** and **stateful** operators.
Stateless operators produce output tuples without buffering the stream.

Operators are either unary (one input stream) or binary (two input streams).
All operators produce a single output stream.
Data flows from sources to a single sink via unary operators (selection, projection) or binary operators (join, union).

### Stateless Operators

| Operator   | Description                                         |
|------------|-----------------------------------------------------|
| Projection | Enumerate fields, functions, and subqueries         |
| Selection  | Filter tuples based on a predicate                  |
| Union      | Combine two streams with the same underlying schema |

#### Projection

Projections are compositions of functions that are enumerated after the `SELECT` keyword.

```sql
SELECT a, b, c FROM s INTO sink
```

```sql
SELECT speed * 3.6 AS speed_m_sec FROM s INTO sink
```

```sql
SELECT CONCAT(firstName, lastName) AS firstNameLastName FROM nameStream INTO firstNameLastNameSink;
```

💡 Use an explicit type constructor when a constant needs an exact type.

```sql
SELECT FLOAT32(3.141) * r FROM stream INTO sink
```

#### Selection

Selections use the `WHERE` keyword to filter the input stream.

```sql
SELECT * FROM s WHERE t == 'sometext' INTO sink
```

Predicates can combine functions, comparisons, and SQL predicate syntax with `AND`, `OR`, and `NOT`:

```sql
SELECT * FROM s WHERE CEIL(speed) != 0 OR altitude == 0 INTO sink
```

```sql
SELECT * FROM transactions WHERE amount > 1000.0 AND status == 'completed' INTO sink
```

`BETWEEN` is inclusive and supports `NOT BETWEEN`:

```sql
SELECT * FROM transactions WHERE amount BETWEEN 100.0 AND 1000.0 INTO sink
```

```sql
SELECT * FROM transactions WHERE amount NOT BETWEEN 100.0 AND 1000.0 INTO sink
```

`IN` supports explicit, non-empty value lists and also supports `NOT IN`; `IN` subqueries are not supported:

```sql
SELECT * FROM s WHERE status IN ('queued', 'running') INTO sink
```

```sql
SELECT * FROM s WHERE status NOT IN ('failed', 'cancelled') INTO sink
```

`IS NULL` and `IS NOT NULL` test nullable values:

```sql
SELECT * FROM s WHERE optional_value IS NULL INTO sink
```

```sql
SELECT * FROM s WHERE optional_value IS NOT NULL INTO sink
```

`IS NaN` and `IS NOT NaN` test whether a numeric value is a floating-point *not a number*:

```sql
SELECT * FROM measurements WHERE reading IS NaN INTO sink
```

```sql
SELECT * FROM measurements WHERE reading IS NOT NaN INTO sink
```

The operand must be numeric. Applying `IS NaN` to a `VARSIZED`, `BOOLEAN`, or `CHAR` field is
rejected when the query is registered. Integer operands are accepted but are never NaN, so `IS NaN`
is always false for them. Infinities are not NaN.

💡 `IS NaN` follows SQL three-valued logic, see [null handling](../technical/null_handling.md) for
more details.

The equivalent function-call spelling `ISNAN(x)` is also available, which is what you need in a
projection: `SELECT ISNAN(reading) AS invalid FROM measurements INTO sink`.

#### Union

Union combines two input streams with identical schema into one.

```sql
SELECT * FROM s UNION (SELECT * FROM t) INTO sink
```

```sql
SELECT user_id, action, timestamp FROM web_events 
UNION (SELECT user_id, action, timestamp FROM mobile_events) INTO sink
```

💡 Union does not deduplicate values as in classical relational algebra.

### Stateful/Windowed Operators

| Operator    | Description                                         |
|-------------|-----------------------------------------------------|
| Aggregation | Accumulate windows of a single stream               |
| Join        | Combine two streams in windows based on a predicate |

Stateful operators require more context than a single tuple to produce an output.
In batch systems, these operations would require all input data to be seen before emitting results.
This is not feasible in stream processing systems that deal with unbounded datasets.
Therefore, we chunk the stream up into **windows**.

#### Window Types

Two window types are supported:

**Tumbling Windows**

Tumbling windows chunk the stream into disjoint subsets, for example for timestamps `(1...6)` and a window size of 3 `[1 2 3][4 5 6]`.

Syntax: `WINDOW TUMBLING(<timestamp_field>, <size><unit>)`

```sql
WINDOW TUMBLING(ts, SIZE 1 SEC) INTO sink
```

**Sliding Windows**

Sliding windows chunk the stream into overlapping subsets, for example: `[1s 2s][2s 3s][3s 4s]`

Syntax: `WINDOW SLIDING(<timestamp_field>, SIZE <size><unit>, ADVANCE BY <size><unit>)`

💡 The timestamp field needs to be of type UINT64, with a millisecond resolution.

```sql
WINDOW SLIDING(ts, SIZE 1 SEC, ADVANCE BY 100 MS) INTO sink
```

#### Window Measures

Two window measures are supported:

**Event Time**

Event time uses timestamps defined in the tuples themselves to assign them to the correct windows.

💡 For binary windowed operators like joins, the timestamp field must have the same name for both input streams.

**Ingestion Time**

Ingestion time assigns tuples to windows based on the timestamp when the tuple was first ingested into the system.
We omit the timestamp field specifier in the window definition:

```sql
WINDOW TUMBLING(SIZE 1 MIN) INTO sink
```

#### Aggregation

Aggregations allow you to compute summary statistics over windows of data.
Common aggregation functions include mathematical operations like `MAX`, `MIN`, `SUM`, `AVG`, and statistical functions like `MEDIAN`.

```sql
SELECT MAX(price) FROM bid GROUP BY ticker WINDOW SLIDING(ts, SIZE 10 SEC, ADVANCE BY 1 SEC) INTO sink
```

```sql
SELECT MEDIAN(oxygen_level) FROM health_sensor WINDOW TUMBLING(ts, SIZE 100 MS) INTO sink
```

```sql
SELECT COUNT(*) AS event_count, AVG(response_time) AS avg_response 
FROM api_requests 
GROUP BY endpoint 
WINDOW TUMBLING(ts, SIZE 5 MIN) INTO sink
```

Windowed aggregations support an optional `GROUP BY` clause to specify grouping keys.
A `HAVING` clause applies filters to aggregated results.

```sql
SELECT ticker, MAX(price) AS max_price, MIN(price) AS min_price
FROM stock_quotes 
GROUP BY ticker 
WINDOW TUMBLING(ts, SIZE 1 MIN)
HAVING MAX(price) > 100.0 AND COUNT(*) >= 10 INTO sink
```

#### Join

Joins combine tuples from two input streams based on a condition within a window.
Only tuples that satisfy the join predicate are included in the output.

```sql
SELECT * FROM s INNER JOIN (SELECT * FROM t) ON sid = tid WINDOW TUMBLING(ts, SIZE 1 MIN) INTO sink
```

```sql
SELECT order_id, customer_id, amount 
FROM orders
INNER JOIN (SELECT * FROM payments p) ON order_id = payments_order_id 
WINDOW SLIDING(ts, SIZE 30 SEC, ADVANCE BY 5 SEC) INTO sink
```

💡 Currently, the timestamp field is required to have the same name in both input streams.

### Table-Valued Functions

| Operator         | Description                                                |
|------------------|------------------------------------------------------------|
| MODEL_INFERENCE  | Run an ONNX ML model on each tuple in a stream             |

#### MODEL_INFERENCE

`MODEL_INFERENCE` runs a registered ML model on each input tuple and appends the model's output fields to the result.
Models must be registered with `CREATE MODEL` before use.

**Registering a model:**

```sql
CREATE MODEL iris ('/path/to/iris.onnx')
INPUT (p1 FLOAT32, p2 FLOAT32, p3 FLOAT32, p4 FLOAT32)
OUTPUT (setosa FLOAT32, versicolor FLOAT32, virginica FLOAT32);
```

- The `INPUT` fields must match the model's input tensor shape and types. Each field maps to one element of the input tensor.
- The `OUTPUT` fields must match the model's output tensor shape and types.
- The following model formats are supported:
    - ONNX
    - TensorFlow (TF frozen graph / graph text, SavedModel, MetaGraph)
    - LiteRT (formerly TFLite)
    - PaddlePaddle
- Only `FLOAT32` tensor element types are currently supported.

**Using a model in a query:**

```sql
-- Direct stream input: each tuple's fields are fed to the model
SELECT * FROM MODEL_INFERENCE(iris, stream) INTO result;
```

The output schema contains all fields from the input stream followed by the model's output fields.

**Using a subquery as input:**

```sql
-- Decode base64-encoded image data before feeding to a model
SELECT c0, c1, c2, c3, c4, c5, c6, c7, c8, c9
FROM MODEL_INFERENCE(mnist, (SELECT FROM_BASE64(pixels) AS pixels FROM stream))
INTO result;
```

When the model input is defined as `VARSIZED`, a single binary blob (e.g., raw tensor bytes) is passed directly to the model runtime. This is useful for image data or pre-packed tensors.

**Nesting models (chaining inference):**

```sql
-- Feed the output of one model into another
SELECT * FROM MODEL_INFERENCE(model_b, MODEL_INFERENCE(model_a, stream)) INTO result;
```

💡 `CREATE MODEL` requires the OpenVINO model converter (`ovc`) to be installed on the process that handles the statement. If it is not available, model registration will fail.

---
## Functions

A function (also known as scalar expression) specifies an operation on one or more fields.
For example, `SELECT a + b FROM stream INTO sink` uses the `ADD` function.
Every expression is a function, including field access and constants.
We refer to input parameters as *input functions*.

Functions are either unary (one input) or binary (two inputs).
`ABS` is a unary function, while `+` is a binary function.

### Supported Functions

#### **Base**

| Function                 | Example                                      |
|-------------------------------|-------------------------------------------------------|
| Access a field           | `SELECT x FROM s INTO sink`                  |
| Define a constant        | `SELECT 42 FROM s INTO sink`                 |
| Rename an input function | `SELECT x AS x1 FROM s INTO sink`            |
| Cast an input function   | `SELECT CAST(x AS FLOAT64) FROM s INTO sink` || Cast string to unix timestamp | `SELECT CASTTOUNIXTS(ts) FROM s INTO sink`   |
| Cast unix timestamp to string | `SELECT CASTFROMUNIXTS(ts) FROM s INTO sink` |

#### **Arithmetical**

| Function                                        | Example                                 |
|-------------------------------------------------|-----------------------------------------|
| Addition                                        | `SELECT x + 10 FROM s INTO sink`        |
| Subtraction                                     | `SELECT x - y FROM s INTO sink`         |
| Division                                        | `SELECT x / y FROM s INTO sink`         |
| Multiplication                                  | `SELECT x * y FROM s INTO sink`         |
| Exponentiation                                  | `SELECT EXP(x, y) FROM s INTO sink`     |
| Power                                           | `SELECT POW(x, 2) FROM s INTO sink`     |
| Square Root                                     | `SELECT SQRT(x) FROM s INTO sink`       |
| Modulo                                          | `SELECT x % y FROM s INTO sink`         |
| Round to the nearest integer larger than `x`    | `SELECT CEIL(x) FROM s INTO sink`       |
| Round to the nearest integer smaller than `x`   | `SELECT FLOOR(x) FROM s INTO sink`      |
| Round a float to the specified number of digits | `SELECT ROUND(x, 4) FROM s INTO sink`   |
| Absolute Value                                  | `SELECT ABS(x) FROM s INTO sink`        |

#### **Boolean/Comparison**

| Function           | Example                                                        |
|--------------------|----------------------------------------------------------------|
| Logical `AND`      | `SELECT * FROM s WHERE a AND b INTO sink`                      |
| Logical `OR`       | `SELECT * FROM s WHERE a OR b INTO sink`                       |
| Equal              | `SELECT * FROM s WHERE a == 42 INTO sink`                      |
| Not Equal          | `SELECT * FROM s WHERE a != 42 INTO sink`                      |
| Greater            | `SELECT * FROM s WHERE a > b INTO sink`                        |
| Greater or Equal   | `SELECT * FROM s WHERE a >= b INTO sink`                       |
| Less Than          | `SELECT * FROM s WHERE a < b INTO sink`                        |
| Less Than or Equal | `SELECT * FROM s WHERE a <= b INTO sink`                       |
| Between            | `SELECT * FROM s WHERE a BETWEEN 1 AND 5 INTO sink`            |
| Not Between        | `SELECT * FROM s WHERE a NOT BETWEEN 1 AND 5 INTO sink`        |
| In value list      | `SELECT * FROM s WHERE a IN (1, 5) INTO sink`                  |
| Not In value list  | `SELECT * FROM s WHERE a NOT IN (1, 5) INTO sink`              |
| Is Null            | `SELECT * FROM s WHERE a IS NULL INTO sink`                    |
| Is Not Null        | `SELECT * FROM s WHERE a IS NOT NULL INTO sink`                |
| Is NaN             | `SELECT * FROM s WHERE a IS NaN INTO sink`                     |
| Is Not NaN         | `SELECT * FROM s WHERE a IS NOT NaN INTO sink`                 |

#### **Other**

| Description                     | Example                                              |
|---------------------------------|------------------------------------------------------|
| Concatenate variable-sized data | `SELECT CONCAT(text1, text2) FROM s INTO sink`       |
| Encode to base64                | `SELECT TO_BASE64(data) FROM s INTO sink`            |
| Decode from base64              | `SELECT FROM_BASE64(encoded) FROM s INTO sink`       |
| Cast to a different type        | `SELECT CAST(x AS FLOAT64) FROM s INTO sink`         |
| String length                   | Function `CHAR_LENGTH` documentation coming soon.    |
| Byte length                     | Function `OCTET_LENGTH` documentation coming soon.   |
| Extract a timestamp component   | Function `EXTRACT` documentation coming soon.        |

`TO_BASE64` and `FROM_BASE64` convert between raw binary data (`VARSIZED`) and base64-encoded text (`VARSIZED`).
They use OpenSSL's EVP base64 implementation. These functions are particularly useful with `MODEL_INFERENCE` to
pass binary tensor data through SQL queries (see [MODEL_INFERENCE](#model_inference)).

`CAST` converts a field from one type to another using standard SQL syntax: `CAST(field AS TargetType)`.
For numeric-to-numeric conversions (e.g., `INT32` to `FLOAT64`), a direct type cast is performed.
When casting from `VARSIZED` (string) to a numeric type, all characters except digits (`0-9`), `.`, `+`, `-`, `e`, and `E` (scientific notation) are stripped before parsing.
For example, `"1 234.56"` becomes `1234.56` and `"12?3"` becomes `123`.

```sql
SELECT CAST(price AS FLOAT64) FROM s INTO sink
```

```sql
SELECT CAST(text_value AS INT32) AS parsed_value FROM s INTO sink
```

We can combine functions into nested structures:
```sql
SELECT POW((x AS actual) - (y AS predicted), 2) FROM s INTO sink
```
This calculates the squared error between a prediction and ground truth.
Query compilation traces expression trees at compile time, producing efficient machine code instead of runtime evaluation. 

#### **Aggregation**
| Function | Example                                                                              |
|----------|--------------------------------------------------------------------------------------|
| Sum      | `SELECT SUM(x) FROM s WINDOW TUMBLING(ts, SIZE 30 SEC) INTO sink`                    |
| Min      | `SELECT MIN(x) FROM s WINDOW TUMBLING(ts, SIZE 10 MIN) INTO sink`                    |
| Max      | `SELECT MAX(x) FROM s WINDOW SLIDING(ts, SIZE 10 SEC, ADVANCE BY 2 SEC) INTO sink`   |
| Count    | `SELECT COUNT(x) FROM s WINDOW SLIDING(ts, SIZE 1 SEC, ADVANCE BY 100 MS) INTO sink` |
| Average  | `SELECT AVG(x) FROM s WINDOW SLIDING(ts, SIZE 1 MIN, ADVANCE BY 15 SEC) INTO sink`   |
| Median   | `SELECT MEDIAN(x) FROM s WINDOW TUMBLING(ts, SIZE 1 SEC) INTO sink`                  |

