# Bridge

The bridge connects the Rust coordinator with NebulaStream’s C++ components.  
It allows calls in both directions and translates the information exchanged between them.  
It connects four parts of the system: C++ frontends, the C++ SQL planner, the Rust catalog, and embedded C++ workers.  
For the overall architecture and request flow, see the [coordinator README](../README.md).  

## Frontend Access

The bridge provides C++ frontends with an interface to the Rust coordinator.  
Through this interface, a frontend can start a coordinator, submit SQL statements, and receive their results.  
Results include the statement’s output and, when a query is created, information about that query.

The coordinator’s lifetime is tied to the handle exposed through the bridge.  
Releasing the coordinator handle begins shutdown of its Rust runtime.

## Planning

The Rust coordinator calls the C++ planner to turn a SQL statement into a coordinator request.
For a new query, the planner also returns the optimized plan as protobuf bytes.
The coordinator stores those bytes in the catalog and passes them to a second call that places the query on the current workers.
Placement returns the fragments, their assigned workers, and the IDs of the sources and sinks that each query uses.
This lets the coordinator place a stored plan again without parsing the SQL or selecting new sources.

## Catalog Access During Planning

The C++ planner uses catalog information to understand a statement and decide where a query can run.  
Through the bridge, it can look up sources, sinks, models, workers, and network connections.  
It also registers the sources and sinks that a query defines inline, in the transaction of the request.

See the [model README](../model/README.md) for the catalog’s operations and transaction model.

## Embedded Workers

For embedded deployments, the bridge connects the Rust controller to C++ workers running in the same process.  
It provides access to worker creation and the operations needed to start, stop, and inspect query fragments.  
The bridge passes the controller’s start, stop, and status requests to the embedded C++ worker, then returns the worker’s results to the controller.  
The worker loops and worker communication behavior are described in the [controller README](../controller/README.md).

## Results and Errors

Rust and C++ use different representations for statements, query plans, catalog entries, and worker status.  
The bridge translates these representations as information crosses the language boundary.  
A C++ failure reaches Rust as an exception whose message starts with its error code.  
A failure of a statement or a wait reaches a C++ frontend as a code and a message in the result of the call.  

## Testing

The bridge provides support for testing the C++ planner against the Rust catalog without starting a complete coordinator.

These tests use the same catalog interface as normal planning, allowing them to check that planning and catalog access work together across the language boundary.
