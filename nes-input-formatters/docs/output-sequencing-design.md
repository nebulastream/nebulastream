# Input Formatter and Fault Tolerance. Part 2: The Sequencing Model

This document describes the model behind the input formatter's output: which tuple goes into which output sequence
number (SN), when it may be emitted, and how barriers and recovery fit in. Part 1,
[output-sequencing-changes.md](output-sequencing-changes.md), explains the new requirements that led here. Any implementation
satisfying the rules in section 2 is acceptable. The prototype is one way to do it (section 7).

---

## 1. Concepts

**Raw buffer.** A slice of the input byte stream with an input SN. Cuts are arbitrary, so a record can span many buffers.

**Owner.** The raw buffer that contains a record's first byte. A record starts at the beginning of the stream, or right
after a record delimiter. If a delimiter is the last byte of a buffer, the next record starts at byte 0 of the next
buffer, which then owns it.

**Output SN.** The tuples of all records owned by raw buffer `S` form output SN `S`. Raw buffers that own no record (for
example, a buffer in the middle of a long record) produce no output SN. Output SNs therefore have gaps.

**Record-owning buffer.** A raw buffer that owns at least one record. Its records fall into up to three groups:

```text
raw buffer S:   [ opening record | complete records ... | trailing record ]
                 ^ starts at byte 0 of S, only if the     ^ starts after S's last delimiter,
                   byte before S is a delimiter             continues into later buffers
```

- **Opening:** only exists if the previous buffer ended exactly on a delimiter, or if `S` is the absolute stream start.
- **Complete inner records:** available as soon as `S` itself is known.
- **Trailing:** needs the following buffers.

**Example.** Delimiter `\n`, five raw buffers:

```text
SN:      10            11           12            13           14
bytes:  "a,1\nb,"     "2\nc,3\n"   "d,4,xxxxx"   "xxxx"       "x\ne,5\n"
owns:    a, b          c            d             –            e
```

- `b` starts in 10 and ends in 11, so it belongs to output SN 10.
- `c` belongs to 11. Buffer 11 ends exactly on a delimiter, so the next record, `d`, starts at byte 0 of 12 and belongs
  to 12.
- `d` spans 12–14 and belongs to 12.
- 13 owns nothing, so there is no output SN 13.
- Predecessors: 10 → 0 (if 10 is the first record-owning buffer), 11 → 10, 12 → 11, 14 → 12.

---

## 2. The rules (the contract)

1. **Ownership.** Every tuple is emitted exactly once, under its owner's SN.
2. **Chunks.** An output SN may be emitted in several chunks with distinct chunk numbers. Exactly one chunk is marked
   last: the one that completes the SN, which also has the highest chunk number.
3. **Predecessor.** Every chunk of SN `S` carries `predecessor = P`, where `P` is the closest earlier record-owning
   buffer, or 0 if there is none in this stream. No chunk of `S` is emitted before `P` is certain, that is, before all
   buffers between `P` and `S` have been seen.
4. **Stream start.** The stream's first buffer is the one without a predecessor. If its SN is not
   `SequenceNumber::INITIAL`, the stream is a replay after recovery, and everything up to its first record delimiter is
   discarded.
5. **Barriers.** A barrier that arrives on raw buffer `B` is emitted exactly once, together with the last chunk of the
   output SN that owns the record containing `B`'s last byte. If `B` ends exactly on a record delimiter, or that record
   is the dropped first record of a replay, it is emitted with the last chunk of the next output SN after `B` instead. If
   that SN doesn't exist yet, the barrier waits.

Everything else, such as how many chunks, their size, and which task emits them, is up to the implementation.

---

## 3. Why the rules fit together

### 3.1 Determinism

Rule 1 depends only on bytes and buffer boundaries. A replay contains the same raw buffers with the same bytes, so every
re-emitted tuple lands in the same SN as before, and downstream deduplication by SN is correct.

### 3.2 Emission order

Output can leave the formatter in any order. Downstream progress tracking follows predecessors, not numeric order. An SN
counts as complete when its last chunk and all chunk numbers below it have arrived, and progress advances when an SN's
predecessor is already complete. Rule 3 makes that chain exist and be correct from the first chunk of every SN.

### 3.3 When an SN can be emitted

Two conditions decide whether a chunk of `S` can go out:
- **Predecessor known:** all buffers between `P` and `S` have arrived, and none of them owns a record.
- **Some part of `S` is ready:** for example, the inner records once `S` arrived, or the trailing record once the buffer
  containing its end arrived.

In the example, SN 12 can emit nothing until 14 arrives, because `d` is its only record. SN 14's predecessor is only
certain once 13 has arrived. SN 11 can be emitted as soon as 10 and 11 are known. Whichever piece of work completes a
condition can emit the chunk. No one has to wait or poll.

### 3.4 Recovery

```text
before crash:  ... | B (barrier) | B+1 | B+2 | ...      checkpoint completes, log truncated up to B
after  crash:        replay:       B+1 | B+2 | ...      B+1 has no predecessor, SN != INITIAL
```

- The formatter can't tell whether `B+1` starts with a complete record. By rule 4 it drops everything up to the first
  delimiter of the replay.
- **`B` doesn't end on a delimiter.** The dropped data is the rest of the record containing `B`'s last byte. By rule 5,
  the barrier traveled with exactly that record's SN, so the completed checkpoint covered it.
- **`B` ends exactly on a delimiter.** The dropped data is a complete record starting at byte 0 of `B+1` (or later), owned
  by the next output SN after `B`. By rule 5, the barrier traveled with that SN, so the checkpoint covered it as well.
- The rest of the covering SN is re-emitted, and downstream drops it as a duplicate. From there on, the output equals the
  pre-crash output.

So a barrier can stay with `B`'s own records in the common case. It must move forward only when `B` ends exactly on a
delimiter, because the record dropped after recovery then belongs to a later SN that a checkpoint on `B` wouldn't cover.

### 3.5 Barriers on buffers without a record

If `B` owns nothing and contains no delimiter, it lies inside a record that started in an earlier buffer `P`. That record
contains `B`'s last byte, so by rule 5 the barrier travels back to SN `P`. This is safe: `P` can't have finished yet,
because its last record continues through `B`, and the replay from `B+1` drops the rest of exactly that record.

For this to be deterministic, the formatter only emits a record that spans several buffers once it has seen all of them,
including their barriers. Otherwise `P` could finish just before `B`'s barrier arrives.

A buffer that owns nothing but ends on a delimiter (it holds only the end of a record) behaves like any buffer ending on
a delimiter: its barrier moves to the next output SN.

---

## 4. Interaction with the rest of the pipeline

- Each emitted chunk is one "incoming chunk" for the downstream operators. For each chunk, the formatter runs open → records
  → close with that chunk's SN, chunk number, last-chunk flag, predecessor and barriers.
- The emit operator may split a chunk further into several output buffers. It renumbers them and keeps "exactly one
  last chunk, on the highest number".
- Window operators use the same metadata for their own progress tracking.
- An input buffer may produce no output, if all of its records belong to an SN that can't be emitted yet. It may also
  produce output for several SNs.

---

## 5. Edge cases

| Case | Behavior |
|---|---|
| Record spans many buffers | Belongs to the buffer of its first byte. The buffers in between own nothing and produce no output SN |
| Buffer ends exactly on a delimiter | The next record belongs to the next buffer |
| Record consisting only of a delimiter (empty line) | Not a record; produces no tuple |
| Regular stream (`INITIAL`) | The first record is complete and kept. The first record-owning SN gets predecessor 0 |
| Replay whose first buffer(s) own no record | Discarded up to the first delimiter. The first record-owning SN after that gets predecessor 0 |
| Final record without trailing delimiter | Never completes: dropped, and its SN never finishes. Needs an end-of-stream signal (open point) |
| Barrier on a buffer inside a long record | Travels back to the SN that owns that record |
| Barrier on a buffer ending on a delimiter, with no later record-owning buffer | Held; never emitted without an end-of-stream signal (open point) |
| Input SN missing (gap that never closes) | Everything after it that depends on it is held |

---

## 6. Validating an implementation

The properties to test (as `OutputSequencingTest.cpp` does) on random buffer cuts with shuffled, multi-threaded execution,
for both a regular stream and a replay starting mid-record, exactly on a record boundary, and on buffers owning no record:

- every output SN has exactly one last chunk, on its highest chunk number, with unique and contiguous chunk numbers;
- all chunks of an SN have the same predecessor; the predecessors form a chain over exactly the record-owning SNs, starting
  at 0;
- every expected tuple appears exactly once, under its owner's SN; in a replay, exactly the records before the first
  delimiter are missing;
- every barrier appears exactly once, with the SN that owns the record containing its buffer's last byte, or with the next
  output SN if its buffer ends on a delimiter or that record was dropped.

End to end, `nes-fault-testing/configs/deferred_input_formatter.yaml` covers the same ground. It defers the formatter into
a checkpointed region, lets barrier buffers overtake others, crashes after checkpoints, and checks the result with a
checksum sink.

---

## 7. Technical reference (prototype)

- **SequenceShredder (unchanged core).** Decides which task assembles a record that spans buffers. New: it identifies the
  stream's first buffer (the one with predecessor 0) and works with SNs relative to it.
- **InputFormatter.** Per raw buffer:
  1. index it;
  2. let the shredder resolve spanning records;
  3. determine each spanning record's owner (the first buffer contributing a byte) and drop the headless first record of a
     replay;
  4. hand the buffer description, its complete records, the spanning records and the barriers to the OutputSequencer;
  5. emit the chunks it returns.

  Spanning records are copied into memory owned by the record, because another task may emit them later.
- **OutputSequencer (new, mutex-protected).** Keeps per-SN state: which record groups exist, which are ready or already
  emitted, the predecessor, barriers and chunk counter. It returns the chunks that the calling task's input made ready.
  - It routes each buffer's barriers once that is decidable. The barriers stay with the buffer's own SN, go back to the
    previous record-owning SN, or wait for the next one. A spanning record becomes emittable only after all buffers it
    spans are registered.
  - It tracks the lowest input SN not yet seen. Below that, everything is resolved in order: predecessors, hand-over of
    barriers that wait for the next record-owning SN, and cleanup of finished state.
  - Above it, predecessors are found by walking back over buffers that own no record, so an SN doesn't wait for unrelated
    gaps.
- **Pipeline.** The raw scan lets the formatter run one open/execute/close cycle per chunk. The pipeline doesn't close
  again afterward (`OpenReturnState::FINISHED`). Operator state is replaced on re-open and cleared between chunks.

Code: `src/OutputSequencer.cpp`, `src/InputFormatter.cpp` (`createSpanningRecord`, `indexAndSequenceBufferProxy`,
`emitFormattedRecords`), `src/SequenceShredder.cpp` (`shiftSequenceNumber`).
