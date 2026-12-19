# Model

The `model` crate provides the Rust interface to the coordinator catalog.  
It represents catalog data as Rust types and defines the operations that read and change that data.  
Other coordinator components use these types and operations instead of working with the database schema directly.

## Catalog Operations

Catalog operations cover creating and retrieving entries.  
Some drop operations delete matching entries immediately.  
Dropping a query or worker instead records a desired lifecycle state that the controller reconciles asynchronously.  
A dropped worker stays in the catalog.  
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
