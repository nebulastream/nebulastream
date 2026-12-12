# Controller

The controller starts and stops query fragments and records their state in the [coordinator catalog](../README.md).

## Worker Loops

The controller runs one [loop](src/worker_loop.rs) per managed worker address.
Each loop polls periodically and also runs a round when the catalog signals a change or a start returns.

Each round reads the worker's status first, then fetches the worker's nonterminal fragment rows (**managed fragments**) from the catalog.
The status lists all active fragments, including those still compiling, and all terminations since the last fully recorded status.
If the loop fails to record a fragment transition, it requests those terminations again on the next round.

## Fragment Corrections

[`reconcile`](src/fragment/transition.rs) compares the worker's status with each fragment's desired state.
The desired state `Completed` means the fragment should run to completion.

| Worker reports             | Desired state | Action                                             |
|----------------------------|---------------|----------------------------------------------------|
| Absent                     | Completed     | Start the fragment                                 |
| Absent                     | Stopped       | Record Stopped                                     |
| Started or Running         | Completed     | Record any advance                                 |
| Started or Running         | Stopped       | Record any advance and stop in the placement's mode |
| Terminated                 | Either        | Record Failed on error, otherwise the desired state |
| Active but unmanaged       | —             | Stop hard because peers may already be gone        |

The loop records only state advances, so late reports cannot move a fragment back.
The catalog chooses [one stop mode per placement](../model/README.md#how-does-the-catalog-choose-a-stop-mode).
If a stop request lacks a mode, the loop logs an error and requests a hard stop.

## Starts and Stops

Each [start or stop](src/fragment/calls.rs) runs in a separate task so slow calls cannot block status checks.
The loop skips duplicate calls in flight.
The start task retries transient failures after one status interval.
The loop marks the fragment as failed on a permanent error or when retries run out.

The loop tracks stops by fragment ID and mode, so a hard stop can interrupt a graceful stop.
For example, if B's worker disappears, fragment A could wait forever to flush data to B.

```mermaid
sequenceDiagram
    participant L as Worker loop for A
    participant W as Worker running A
    L->>W: Stop A gracefully
    Note over W: A waits for B to accept data
    Note over L: The catalog escalates to Hard
    L->>W: Stop A hard
    W-->>L: Late reply to the graceful stop
    Note over L: The hard stop remains in flight
```

A stop reply clears only the matching call.
The loop waits for the next status to confirm termination.
Each round retries the stop while the fragment remains active, unless the same stop is still in flight.

## Worker States

A successful status request marks the worker `Active`.
The loop retries connection and status failures after one status interval and marks the worker `Unreachable` after repeated failures.

A removal request fails the worker's active fragments in the catalog.
The loop then stops them as unmanaged fragments.
It marks the worker `Removed` and exits when the worker reports no active fragments or repeatedly fails to respond.

## Communicating with Workers

Remote and embedded workers support the same start, stop and status calls.
For remote workers, the loop reuses a gRPC channel that reconnects on demand.
For embedded workers, the loop launches the worker on first connection and calls it directly in the coordinator process.
