# Model

The `model` crate provides the Rust interface to the coordinator catalog.  
It represents catalog data as Rust types and defines the operations that read and change that data.  
Other coordinator components use these types and operations instead of working with the database schema directly.

## Catalog Operations

Catalog operations cover creating and retrieving entries.  
Some drop operations delete matching entries immediately.  
Dropping a query or worker instead records a desired lifecycle state that the controller reconciles asynchronously.  
A dropped worker stays in the catalog, but the catalog rejects new placements on it as soon as removal begins.
The model also defines the state changes available to workers and query fragments.

## Query lifecycle

The **desired state** records the user's intent.
It starts at `Completed` so the query runs until its input ends.
Both `STOP QUERY` and `DROP QUERY` request a stop for the fragments.
`STOP QUERY` sets the desired state to `Stopped` and keeps the query and its name.
`DROP QUERY` sets it to `Dropped`, releases the name immediately and deletes the query once all fragments terminate.
A dropped query cannot restart.

The catalog derives the **observed state** from the fragments.
A query counts as terminated as soon as it reaches `Completed`, `Stopped` or `Failed`.
When one fragment fails, the catalog marks the query as `Failed` and requests a stop for the remaining fragments.

### How does the catalog choose a stop mode?

The query row stores one **stop mode** for the whole placement.
A new placement starts with no mode.
STOP and DROP normally choose `Graceful` so sinks can flush pending data.

A worker counts as lost when the catalog observes `Unreachable` or `Removed`.
Loss alone neither stops the query nor fails its fragments.
If the lost worker hosts a fragment in `Pending`, `Started` or `Running`, STOP and DROP choose `Hard`.
If such a worker disappears during a graceful stop, the catalog escalates that stop to `Hard`.

The arrows below show where each fragment sends data.
Assume the other workers stay reachable.

| Data flow | What happens when A's worker goes offline? | Effect of STOP or DROP |
|-----------|---------------------------------------------|------------------------|
| `A → B` | A keeps running while disconnected. | B stops hard, and A still gets a hard stop when it returns. |
| `A → B → C` | A still has work to do. | B and C stop hard, so B can lose data that it could still flush to C. |
| `A → C ← B` | The catalog already shows `Completed` or `Stopped` for A's table scan. | B and C can stop gracefully. |

A fragment failure selects `Hard` even without a user request.
Explicit worker removal fails that worker's active fragments.
The first failure that the catalog receives determines the query error, regardless of the workers' timestamps.

Escalation preserves the user's desired state.
Worker recovery, coordinator restarts and repeated requests cannot weaken a stop.
Only a successful replacement clears the mode.

### When can the catalog replace a placement?

A placement assigns fragments to workers and links the query to its sources and sinks.
The catalog can replace it only when every old fragment has terminated and the query's desired state is `Completed`.

For example, query 7 has two fragments on different workers.
The user stops the query after the first fragment fails.

| Event                        | Fragment 11 | Fragment 12 | Observed state of query 7 | Desired state of query 7 |
|------------------------------|-------------|-------------|---------------------------|--------------------------|
| Both fragments are running   | `Running`   | `Running`   | `Running`                 | `Completed`              |
| Fragment 11 fails            | `Failed`    | `Running`   | `Failed`                  | `Completed`              |
| `STOP QUERY WHERE ID = 7`    | `Failed`    | `Running`   | `Failed`                  | `Stopped`                |
| Fragment 12 stops            | `Failed`    | `Stopped`   | `Failed`                  | `Stopped`                |

Without the user's stop, the catalog could accept a new placement as soon as fragment 12 stops.
With the stop, automatic redeployment must skip query 7.
An explicit restart must set the desired state back to `Completed` and replace the placement in one transaction.
If the new placement fails, a rollback preserves the user's stop.

### What changes on replacement?

The [catalog operation](src/query/placement.rs) has no SQL statement yet.
It keeps the query ID, name, SQL and global plan.
It resets the observed state to `Pending`, clears the stop mode, error and timestamps, and gives the new fragments fresh IDs.
It rebuilds all source and sink links from the new placement.

| Source or sink | What happens to the old entry?                                                          |
|----------------|-----------------------------------------------------------------------------------------|
| Shared         | It remains available to other queries.                                                  |
| Anonymous      | It stays with the query because the global plan refers to it.                           |
| Internal       | The catalog deletes it because the new fragments may use different network connections. |

### When is it safe to start the new fragments?

Two placements of the same query must never write to sinks concurrently.
The engine must finish all writes before reporting termination, even on failure.
When the coordinator removes an unreachable worker,
the [catalog triggers](../migration/README.md#database-rules) mark its active fragments as failed without confirmation from the worker.
The coordinator must then rule out further writes from that worker before starting the new fragments.

## Statements and Results

A statement represents one operation that can be applied to the catalog, such as creating a worker, retrieving queries, or removing a source.  
It contains the data required to perform that operation.

Executing a statement produces a result that contains the affected catalog data.

## Transactions

Some catalog operations change several related entries.  
Executing a statement applies them within a transaction, which treats them as one complete operation.

A transaction is committed when every change succeeds.  
If any change fails, the transaction is rolled back and none of its changes remain in the catalog.

For example, creating a query also stores its fragments and its connections to sources and sinks.  
If any part of that operation fails, the complete change is rolled back.
