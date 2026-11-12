# Input Formatter and Fault Tolerance. Part 1: New Requirements and Changes

This document explains which **new requirements** came up when the input formatter was used inside a fault-tolerant
(checkpointed) region, and **what** changed conceptually to meet them. Part 2,
[output-sequencing-design.md](output-sequencing-design.md), describes the resulting model. A short technical reference
for the prototype is at the end of each document.

The current code (commit `2ac267ca1c`) is a prototype. A production version doesn't need to reproduce it 1:1. It must
behave the same with respect to the requirements below.

---

## 1. Setting

With fault tolerance enabled, every region's entry gateway logs incoming buffers and periodically injects checkpoint
barriers. A checkpoint completes once everything downstream has processed the data up to the barrier. The gateway can
then drop that part of its log. After a crash, the region restarts and the gateway replays its log from the position
after the last completed checkpoint. Downstream, every receiver deduplicates by sequence number (SN) and tracks progress
by following the `predecessor` links between SNs.

Moving input formatting to the node behind the region's entry gateway (`defer_input_formatter`) places the formatter
**inside** such a region. Its input is the raw byte stream, cut into buffers at arbitrary positions, so records often span
several buffers. Its output is formatted tuples that downstream deduplicates and tracks.

The input formatter was designed for a stream that is processed once, from its beginning, with as much parallelism as
possible. Placing it inside a checkpointed region adds four requirements that were not part of that design.

---

## 2. New requirements

### Requirement 1: Deterministic output SNs

A task emits everything it formats under the SN of the raw buffer it processes. That includes a record that started in an
earlier buffer but was completed by this task. Which task completes a record that spans buffers depends on thread
scheduling. For a stream processed once, this is fine and keeps tasks independent.

Replay-based recovery adds a new need. After recovery, the formatter emits the replayed data again, and downstream drops
everything with an SN it has already seen completely. That only works if a tuple lands in the same SN in both runs.
Otherwise it is delivered twice or not at all.

**Requirement:** each formatted tuple's output SN must be a function of the input bytes and buffer boundaries only.

### Requirement 2: Predecessors that match the output SNs

The output predecessor is taken from the input buffer (`N-1`). That matches output SNs that mirror input SNs one to one.
Once output SNs follow where records start (requirement 1), some input SNs produce no output at all: a buffer in the
middle of a long record contains no record start. A predecessor that points at such an SN would stall downstream progress
tracking.

Downstream also takes the predecessor from the **first chunk** of an SN that arrives. So the value must be final on the
first chunk.

**Requirement:** every output SN carries the previous output SN that actually exists as its predecessor, and that value is
known before the SN's first chunk is emitted.

### Requirement 3: Starting in the middle of a stream

After recovery, the formatter starts with a fresh state on a replayed stream that begins somewhere in the middle, for
example at SN 728. Two things are new compared to a stream that is read from the start.

- The structure that resolves records spanning several buffers (the SequenceShredder) uses a fixed-size ring laid out
  for a stream that starts at SN 1. A stream starting at 728 never fills the ring positions below it, so after the first
  wrap-around every buffer appears out of range.
- The first replayed buffer usually starts in the middle of a record. The formatter can't complete that record, because
  its beginning is not in the replay.

**Requirement:** accept a stream that starts at any SN, and drop the incomplete first record. Since we can't tell whether
the first buffer starts with a complete record or with the tail of one, the first record is **always** dropped when the
stream doesn't start at the very beginning. That is only safe if the checkpoint already covered it (requirement 4).

### Requirement 4: Barriers must protect what recovery drops

Barriers are new to the input formatter. A barrier says: everything before this point is processed downstream, so the log
up to here may be dropped. For raw input with records spanning buffers, "everything before this point" is subtle:

- A record that starts in the barrier buffer and continues into the next buffer must be covered. Otherwise the log no
  longer has its beginning.
- The record that recovery drops (requirement 3) must be covered. It lies right after the barrier buffer, and it is
  dropped even if it is complete.

**Requirement:** a barrier must leave the formatter only together with output that guarantees both points.

---

## 3. What changed (conceptually)

### 3.1 Records have a fixed owner (requirement 1)

A record belongs to the raw buffer that contains its **first byte**. Its formatted tuple is always emitted under that
buffer's SN, no matter which task completes the record or when.

This makes the output SN deterministic. It also means:
- an input buffer can own zero, one or many records;
- some records of a buffer can only be emitted later, when the buffers containing their end arrive.

### 3.2 Output SNs are emitted in several chunks (requirement 1)

The records of one output SN can become available at different times, in different tasks. An example: the records fully
inside the buffer, and later the record that continues into the next buffer. Rather than holding everything back, the
formatter emits an SN in **chunks** as parts become available. Exactly one chunk is marked last: the one that completes the
SN, which also carries the highest chunk number.

### 3.3 Predecessors refer to the previous record-owning buffer (requirement 2)

The predecessor of output SN `S` is the closest earlier raw buffer that owns at least one record. The first such buffer of
the stream gets predecessor 0. Since this can only be decided when all buffers in between have been seen, an SN waits until
that is the case. It does not wait for unrelated gaps further back.

### 3.4 Stream start is detected, and the first record is dropped after recovery (requirement 3)

- The formatter identifies the first buffer of the stream by its missing predecessor. Sources mark the first buffer this
  way, and the gateway does the same for the first replayed buffer.
- The SequenceShredder now works relative to that first buffer, so any starting SN is fine.
- If that first buffer is not the absolute stream start (`SequenceNumber::INITIAL`), everything up to the first record
  delimiter is dropped.

### 3.5 Barriers travel with the record that contains the barrier buffer's last byte (requirement 4)

A barrier that arrives on raw buffer `B` is emitted with the last chunk of the output SN that owns the record containing
**`B`'s last byte**. That record is also the one a replay from `B+1` would start in, and it is the latest record with bytes
in `B`. Covering its SN covers everything requirement 4 asks for.

- **`B` doesn't end on a delimiter, and `B` contains a delimiter.** Its last record is its own trailing record, so the
  barrier stays with SN `B`.
- **`B` contains no delimiter.** `B` lies inside a single record. It is either a record that starts at `B`'s first byte
  (then the barrier stays with `B`), or one that started earlier. In the second case the barrier goes back to that
  earlier output SN. That SN can't be finished yet, because its last record continues through `B`.
- **`B` ends exactly on a delimiter.** No record contains bytes of `B` beyond that point. The next record starts in a later
  buffer, which is also where a replay would drop data. The barrier therefore moves to the **next output SN after `B`**.

  This is why "always keep the barrier with `B`" was not enough. That was the first idea during this work. If `B` ends
  exactly on a record delimiter, the next record starts in `B+1` and belongs to SN `B+1`. A checkpoint on `B` doesn't
  cover it. Recovery from `B+1` then drops that complete record, and if SN `B+1` hadn't fully reached downstream before
  the crash, the record is lost. Sources that write whole records per buffer hit this case on almost every checkpoint.
- **Fallback.** If the record containing `B`'s last byte is the incomplete first record of a replay, it was dropped and
  has no SN. The barrier then also moves to the next output SN.

Moving a barrier to a later SN only when necessary keeps checkpoints as early as possible. The earlier version of this
work always moved barriers to the next output SN, which is also correct but completes checkpoints later. It also makes
recovery re-send more data that downstream then drops as duplicates.

To make barrier placement deterministic, a record that spans several buffers is only emitted once every buffer it spans
has been seen. Otherwise the earlier SN could finish before a barrier on one of its later buffers arrives.

### 3.6 Pipeline changes that make this possible

Because one input buffer can now produce output for several SNs, the formatter opens and closes the downstream operators
once per emitted chunk, instead of once per input buffer. This required three small runtime changes:
- a return state that tells the pipeline "already closed";
- operator state that is replaced on re-open;
- clearing operator state between chunks.

Section 6 has the details.

---

## 4. Alternatives that were considered

| Alternative | Why not |
|---|---|
| Keep "emit under the processing task's SN" and make the task order deterministic | Would serialize the formatter; loses all parallelism |
| A record belongs to the buffer containing the delimiter *before* it | Barriers could stay on their own buffer. But an SN whose buffer ends exactly on a delimiter can't be completed until the next delimiter arrives, and the stream's last SN never completes without an end-of-stream signal |
| Emit an SN only when all of its records are complete | Simpler chunking, but adds latency proportional to how long records span buffers. The chunked approach gives the same guarantees |
| Wait for *all* earlier buffers before emitting an SN | Simpler predecessor logic, but one slow buffer would delay all later output, not just the SNs that depend on it |

---

## 5. Consequences and open points

These need a decision or proper handling in a production version.

- **More, smaller output buffers.** An SN may go out as several chunks, and a chunk may hold a single record.
- **Held data.** Raw buffers and assembled records are kept until their SN can be emitted. A missing input SN holds back
  everything after it.
- **End of stream.**
  - A final record without a terminating delimiter is dropped, as before. Its SN then never gets a last chunk.
  - Barriers on buffers that end on a delimiter near the end of the stream, with no later output SN, are never
    propagated.
  - Both need an end-of-stream signal. That signal must not fire when the pipeline stops for recovery.
- **Stream-start detection depends on predecessor metadata.** A dedicated "stream start" flag would be more robust than
  "predecessor is 0".
- **Scope.** The SequenceShredder still resolves spanning records on its own. The new sequencing sits next to it. A
  production design might integrate both.
- **Integration testing.** The fault-testing scenario exists but hasn't been run yet (see section 6).

---

## 6. Technical reference (prototype)

Code:
- `src/OutputSequencer.cpp` / `include/InputFormatters/OutputSequencer.hpp`: new. Tracks ownership, chunks, predecessors
  and barriers per SN. Thread-safe through one mutex. The task whose input completes something emits it.
- `src/InputFormatter.cpp`: rewritten. Determines the owner of every record that spans buffers, drops the headless first
  record, and emits ready chunks. Each chunk is one open/close cycle of the child operators.
- `src/SequenceShredder.cpp`: detects the stream head (the buffer with predecessor 0) and shifts SNs relative to it.
  Spanning-tuple logic is unchanged.
- Runtime and operators:
  - `OpenReturnState::FINISHED` (`ExecutionContext.hpp`, `CompiledExecutablePipelineStage.cpp`);
  - `ScanPhysicalOperator::rawScan` passes open/execute/close callbacks to the formatter;
  - `ExecutionContext::setLocalOperatorState` now replaces existing state. Operators used to be opened once per
    invocation; when re-opened, the emit operator would otherwise keep writing into a buffer it had already emitted;
  - `ExecutionContext::clearLocalOperatorStates()` is called after each chunk. Without it, nautilus tracing of the chunk
    loop never terminated.

Tests:
- `tests/UnitTests/OutputSequencingTest.cpp`: new, **untracked**, but already registered in `tests/UnitTests/CMakeLists.txt`.
  It checks all requirements on random buffer cuts, shuffled multi-threaded execution, regular and recovered streams,
  interpreted and compiled.
- `tests/Util/InputFormatterTestUtil.hpp`: input buffers get source-like predecessors, and results are compared as a set
  of tuples instead of a per-buffer grouping.
- Failures not caused by the new sequencing:
  - `SmallFilesTest` doesn't compile (the `SequenceData` signature changed).
  - `ConcurrentSynchronizationTest` hangs, because it bypasses the SN shift for some calls but not for others.

Fault testing (untracked):
- `nes-fault-testing/configs/deferred_input_formatter.yaml` and `nes-fault-testing/systests/defer_slow.test`.
- The scenario defers the formatter into a checkpointed region, reorders barrier buffers ahead of the others, and crashes
  after checkpoints.

Prototype shortcuts:
- one global lock per formatter;
- stream-head detection without compare-and-swap;
- an SN below the stream head causes an endless repeat;
- invariant checks are compiled out in release builds.
