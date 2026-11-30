# Accounted Model Memory for Inference

# The Problem

NebulaStream runs ML models inside a query with `MODEL_INFERENCE`, on the CPU with OpenVINO 2025.3.
A model goes through these stages:
1. `CREATE MODEL` on the frontend converts the model to OpenVINO IR (graph and weights), the payload.
2. The payload travels to the worker inside the serialized query plan, as base64 text in the JSON of every `MODEL_INFERENCE` operator.
3. At pipeline setup, every worker thread compiles its own copy of the model.
   OpenVINO first parses the payload into a model, then compiles it for the CPU, which repacks the weights into the layout its kernels need.
4. Each inference runs on the NES worker thread that processes the record.

We use the following symbols for one worker, one query and one model:

| Symbol | Meaning |
|---|---|
| `K` | `MODEL_INFERENCE` operators in the query that use the same model registration (one `CREATE MODEL`) |
| `T` | worker threads of the worker |
| `S` | payload size (graph and weights) |
| `N` | streams of a compiled model (see below) |
| `a` | memory of one stream: one inference's intermediate results, inputs and outputs |
| `â` | estimate of `a`, computed before compiling |
| `r` | the rest of the worker's memory growth with a model, not explained by the terms above |
| `t` | time of one inference |
| `h` | time to hand an inference to an OpenVINO thread and wait for it |
| `M` | model memory budget of the worker |

`K > 1` happens when one registration is used in different branches of a query, e.g. under `UNION`.
A chain cannot use one registration twice, since the outputs of the second application would collide with the first (`ERROR 2003`); chaining one file needs one registration per application, and each registration is a model of its own with `K = 1`.
The formulas below are per model; a query with several models adds them up.

"Stream" always means an OpenVINO stream (the `num_streams` property), never a NES data stream.
A stream is an inference slot of a compiled model: one graph that holds the buffers of one inference, and one OpenVINO thread that runs inferences on it.
A compiled model with `N` streams runs up to `N` inferences at once, and all its streams share the model's weights.

Memory and threads today, measured with a generated MLP:
- per operator: payload `S`, parsed model `S`, and `T` compiled models of `S + a` each;
- total: `K (2 + T) S + K T a + r`;
- threads: `2 K T` OpenVINO threads, all idle.

This leads to four problems:
- P1. Model memory grows with `T`.
  Every worker thread holds its own compiled model and its own repacked weights, so every thread a device adds costs one `S` per operator.
- P2. Model memory is not accounted.
  The worker's budget (`total_memory_in_bytes`) covers only its buffers, while model memory is heap memory allocated inside OpenVINO.
  A query can therefore take more memory than the device has, and nothing refuses it.
  Linux overcommits memory, so the allocation does not fail with an exception: the OOM killer ends the whole worker.
  A query can only be refused safely if its memory is counted against a budget before it is allocated.
- P3. The model is copied more often than needed.
  The worker holds `K` payloads and `K` parsed models of the same model.
- P4. Deployment has a memory peak far above the memory while the query runs.
  Deserializing the plan copies the base64 text of every model operator several times.

# Goals

- G1. Memory per operator does not grow with `T`. (P1)
- G2. Model memory is accounted against a configured budget, and a query whose models do not fit fails at deployment with an error that names the budget. (P2)
- G3. Inference never computes on more threads than the NES worker threads it runs for.
  This constrains every solution of G1: sharing a model between threads must not start threads that compete with NES for cores.
- G4. Remove the copies and peaks that serve no purpose. (P3, P4)

# Non-Goals

- NG1. We do not tune the configuration to the device (its cores or caches); the worker chooses only from its budget.
  Tuning needs device statistics that the worker does not collect yet.
- NG2. OpenVINO builds other than `THREADING=SEQ`.
  G3 relies on it, and a CMake check refuses other builds.
- NG3. GPUs, NPUs and other OpenVINO devices.
- NG4. Runtimes other than OpenVINO.
- NG5. Changing a running query's configuration when a new query arrives.
  The design keeps it possible, since the payload stays on the worker and the model can be compiled again.
- NG6. Placement by memory.
  Worker capacities in the coordinator are an operator count (`maxOperators`, `WorkerConfig.hpp`), not resources, and nothing tracks what running queries use.
  Until capacities are resources, the worker enforces the budget itself.
- NG7. Worker memory outside the model budget in general: gRPC's receive buffers and the protobuf request while a plan arrives, concurrent deployments, and worker memory above its configured budgets.
  It affects all queries, not only model queries.
- NG8. Model accuracy.
- NG9. Verifying ARM devices and FP16 or INT8 models.
  Both are where the estimates are most likely to be wrong (see "Accuracy of the reservation"); they are the first follow-up (F5).

# Alternatives

## G1: memory per operator

- A1.1. NES worker threads run inferences on a shared compiled model themselves.
  Not possible with OpenVINO's public API: a thread that is not an OpenVINO thread always runs on the first graph.
  It would need a patch to OpenVINO's CPU plugin (a pool of graphs that the calling thread locks), which we would carry on every OpenVINO upgrade.
- A1.2. OpenVINO's asynchronous API (`start_async`).
  The NES thread would not block, but the operator processes one record at a time and would have to be restructured to continue later.
- A1.3. Several records per inference.
  Fewer hand-offs, but it needs a batch dimension in the model and a different operator.
- A1.4. A per-model setting, `CREATE MODEL ... SET (n AS STREAMS)`.
  Implemented and measured, then reverted: the user would have to know the device the model runs on.
- A1.5. A per-operator option in `MODEL_INFERENCE(...)`.
  Same problem as A1.4, plus grammar changes.
- A1.6. A default for `copy_max_size_in_bytes` found by sweeping model sizes.
  The crossover depends on `K`, `T` and the device, not on `S` alone.

## G2: model budget

- A2.1. Use the pooled buffers.
  Pooled buffers have one fixed size and are handed out per tuple batch.
  OpenVINO allocates the parsed model, the repacked weights and the graphs itself, and its public API has no way to give it our memory.
- A2.2. Reserve from the unpooled budget without allocating.
  The unpooled budget also holds operator state (hash maps, paged vectors, VARSIZED data).
  A model deployed first could take the memory a join needs later and fail the join at runtime.
- A2.3. Preallocate the model budget, like the pooled buffers.
  Only the payload is NES memory; OpenVINO would allocate the rest on top, so the memory would be paid twice.
- A2.4. One generic budget for all memory allocated outside NES (`external_memory_in_bytes`), with models as its first user.
  A shared budget brings back the problem of A2.2: one consumer can take the memory another needs.
  A second native runtime gets its own key; the reservation type itself is not model-specific.
- A2.5. A reservation request before `StartQuery`, a separate RPC that returns a token.
  It covers the gRPC receive buffers if the frontend announces the sizes honestly.
  A previous commit (`e80230d5c8`) removed the separate `RegisterQuery` step, and a second call brings back state between calls that the frontend must clean up when the second call fails.
- A2.6. A client-streaming `StartQuery`: the plan without the model bytes first, then the payloads in chunks.
  The worker reserves before the chunks arrive and holds a model once instead of three times.
  No streaming RPC exists in the repo yet; it belongs to the model registry (A4.3), which needs the same upload.
- A2.7. The coordinator decides whether a model fits a worker.
  Not possible yet (NG6); even then the worker's reservation stays the hard check.
- A2.8. Allocate the payload from the unpooled buffers.
  Counted before allocating, but the payload lives as long as the query and would take memory that joins need (A2.2).
- A2.9. A new exception type for a refused model.
  The error-handling design document asks for a new type only if the error is handled differently.
  A refused model fails the query like an exhausted buffer budget, so it stays `CannotAllocateBuffer`; the message names `worker.model_memory_in_bytes`.

## G3: threads

- A3.1. Build OpenVINO with TBB or OpenMP.
  Under the LATENCY hint each inference would be split across all cores of a socket, next to the NES threads, and the worker would need a worker-wide thread budget.

## G4: copies and peaks

- A4.1. Release the payload after compiling.
  Saves `S` per model, but changing the configuration while the query runs (NG5) would need it to compile again.
- A4.2. Release the parsed model after compiling.
  Frees nothing while the query runs: every compiled model keeps it, and some layers use its weights directly.
- A4.3. A model registry on the worker instead of sending models with every plan.
  A separate RPC uploads each model once, in chunks, and plans refer to it by key.
  The model reaches a worker once instead of with every query, queries with the same model share it, the size is known before the bytes arrive, and the 2 GiB protobuf limit no longer applies.
  The worker keeps state: the registry has to be part of the budget, models need a rule for when they are freed, and a restarted worker has lost them.
  It only pays off when queries with the same model run on one worker at the same time, so it is follow-up work (F4).
- A4.4. A generic table of large blobs per plan instead of a table of model payloads.
  Other large blobs (UDF code, lookup tables) would have their own identity and lifetime rules.
  The table is generalized when a second user exists; the protobuf message is versioned with the code, so the rename is cheap.

# Our Proposed Solution

Each `MODEL_INFERENCE` operator compiles its model once and lets all worker threads share it (G1).
The worker reserves every byte it expects the model to need from a separate budget, `worker.model_memory_in_bytes`, from the moment it receives the plan (G2).
OpenVINO runs one thread per stream (G3).
The plan carries each model once, as bytes (G4).

## G1: one compiled model per operator, shared by all worker threads

Each operator compiles the model once with `N` streams, and every worker thread gets its own inference request on that compiled model.
All streams share one copy of the repacked weights.
Per operator, with payload and parsed model held once per model (G4):

    M_copy   = T (S + a)          one compiled model per thread
    M_shared = S + N a            one compiled model, N streams, 1 <= N <= T

`M_copy - M_shared = (T - 1) S + (T - N) a >= 0`, with equality only for `T = 1`.
Shared is preferable for two reasons:
- Scalability: `M_copy` grows by `S + a` with every worker thread, `M_shared` only by `a` with every stream.
- Availability: with a free budget `M`, copies fit only for `T <= (M - 2 S) / (S + a)`, while Shared(1) fits whenever `3 S + a <= M`, for any `T`.

How streams work, read from the OpenVINO 2025.3 source:
- A graph serves one inference at a time and is locked while it runs; only the weights are read-only and shared.
- With `N > 1`, a blocking `infer()` hands the inference to a stream thread, and the NES thread sleeps until it is done.
  With `N = 1`, the inference runs on the calling thread under the graph's lock.
- Streams are created at compile time; no thread is started per inference.
- `N > T` is useless, since each inference blocks one NES thread.
  `N < T` makes NES threads wait for a free stream.
- Each compiled model also starts one callback thread, so Shared has `K (N + 1)` OpenVINO threads instead of `2 K T`.

One compiled model per thread is kept as the Copy case: it needs no hand-off, which matters when `t` is small.

The worker setting `worker.default_query_execution.model_inference.mode` chooses per operator at setup, from what is left of the budget:

| Mode | Choice |
|---|---|
| `MEMORY` (default) | Shared(`min(T, S / â)`), fewer streams down to Shared(1) if they do not fit: stream memory stays below one more copy of the weights |
| `THROUGHPUT` | Copy if `S <= copy_max_size_in_bytes` and the copies fit, else Shared(`T`) down to Shared(1) |

`MEMORY` never copies, since `T (S + â) >= S + T â`.
For the MLPs we measured, `S / â >= T`, so `MEMORY` runs Shared(`T`).
It is the default because the budget is tight on the devices this design targets: `THROUGHPUT` copies whenever the copies fit, which for large models costs more memory and, in our measurements, also throughput (see "Proof of Concept").
The operator also accepts forced Copy and Shared(`N`) cases, which only tests use; the configuration does not accept them.
No query overrides the mode: the query compiler uses one worker-wide `defaultQueryExecution` (`QueryCompiler::compileQuery`).
The mode sits with the other execution policies (`execution_mode`, `bloom_filter`), the budget with the other resources (`total_memory_in_bytes`).

Limits of the choice:
- Each operator decides alone, when its pipeline is set up; pipelines are set up concurrently.
  With `K` operators of one model, the first one may copy and leave too little for the others, although all `K` would fit shared.
  The same holds across models: model A copies, and model B no longer fits.
  `MEMORY` avoids this in practice because it never copies; deciding once per model and query is F1.
- `THROUGHPUT` decides by a fixed size, `copy_max_size_in_bytes`, which is unlimited by default; a condition that depends on `K`, `T` and the cache is F2.

### Several queries

Queries are served in the order they arrive, and nothing is rebalanced (NG5): a query under `THROUGHPUT` can take the budget a later query then lacks.
- On a remote worker, every query brings its own payload, so it has its own parsed model and its own reservations; `Q` queries of one model hold `2 S` each (F4 shares them).
- On the embedded worker, queries of one registered model share the catalog's payload, and with it the parsed model and its reservation.
  The catalog keeps the payload of every registered model in the process, outside any budget, also when no query uses it.

### Behaviour changes

The default budget is 512 MiB and the default mode is `MEMORY`.
A query whose models need more than the budget is refused where it ran before, and small models such as iris run about three times slower than with per-thread copies.
Deployments with room set `model_memory_in_bytes` and `mode: THROUGHPUT`.
The 512 MiB are a PoC default, not derived from `total_memory_in_bytes`: a model of size `S` needs at least `(3 + K) S` of it.

## G2: a model memory budget

`worker.model_memory_in_bytes` is a budget owned by the BufferManager, next to the pooled and unpooled budgets.
It is a counter: nothing is allocated.
A reservation adds to it, and releasing the reservation subtracts again.
If a reservation does not fit, the worker throws `CannotAllocateBuffer`, as the hash join does when the unpooled budget is exhausted, with a message that names `worker.model_memory_in_bytes`.

What is reserved, and when:

| Memory | Reserved by | Released |
|---|---|---|
| payload, `S` per model | the `StartQuery` handler, before it deserializes the plan | with the last copy of the payload |
| parsed model, `≈ S` per model | the first operator of the model, at setup | with the last operator of the model |
| copy held while the model is parsed, `≈ S` | the first operator of the model, at setup | after the parse |
| repacked weights and streams | each operator, at setup: `T (S + â)` (Copy) or `S + N â` (Shared(`N`)) | with the operator |

Operators of one model share the reservation of the parsed model through a map from (buffer provider, payload) to the reservation, a static in `InferModelPhysicalOperator.cpp` that holds weak references and drops expired entries at the next setup.
A slot for per-payload state, shared by all copies of the payload like its buffer and filled at setup, would hold the same reservation without the static; we keep the map for this change.
A setup that throws never keeps its own reservation, and the shared one only through its operator, which the failed query destroys.
An operator gives its compiled models and its reservations back when its pipeline terminates, and at the latest when it is destroyed.
So every reserved byte belongs to a running operator or a live payload; that no model memory is reserved when the worker shuts down is an invariant of `BufferManager::destroy`, like the absence of leaked buffers.
The parsed model itself lives exactly as long: OpenVINO's parse cache holds it only weakly, and every operator of the model holds it strongly.

The parsed model and the parse copy are taken as `S`.
That is exact for the weights; the graph is held as XML text while it is parsed, and the parsed graph objects are of a different size than the text, so the graph part is approximate.

Pipelines are set up concurrently, while OpenVINO parses one model at a time.
The parse copies of all models of a query are therefore reserved at the same time, which can over-reserve up to `Σ S - max S` during setup and refuse a query that would fit.
A payload that does not arrive over gRPC (embedded worker) is reserved at setup instead of in the handler.

### Plan receipt

When a plan with a model of size `S` arrives:
1. gRPC receives the request into its buffers (`S`).
2. gRPC parses it into a `StartQueryRequest` (`+S`) and frees its buffers right after the parse (`GenericDeserialize` in `grpcpp/impl/generic_serialize.h`).
3. The `StartQuery` handler reserves the payload sizes and refuses the plan if they do not fit.
4. `deserializeQueryPlan` copies the payload out of the request (`+S`, reserved); the request is freed when the handler returns.
5. `SingleNodeWorker::startQuery` checks, without reserving, what setup will reserve at the least: per model the parsed model `S` (and the payload, if it is not reserved yet), unless running operators of the model already hold them, and per operator one compiled model `S`.
   `InferModelPhysicalOperator::minimumModelMemory` computes this bound from the same rules setup reserves by, so the two cannot drift apart.
   If the bound exceeds what is left of the budget, the worker refuses the plan.
   The check runs after deserialization, so a refused plan has already copied its payloads; they are reserved, so this costs work, not budget.

Steps 1 and 2 happen before NES code runs and are not reserved (NG7): up to `2 S` per distinct model while the request is parsed, and `S` until the handler returns.

A refusal in steps 3 or 5 fails the start, so the frontend's start fails and a distributed query unwinds its other local plans.
Setup runs after the start has returned, so a refusal there turns the query `Failed` later, and the other local plans of a distributed query keep running.
Step 5 also runs on the embedded worker, so most refusals happen at start; what remains for setup is the part the lower bound does not see (`â`, Copy instead of Shared(1), concurrent deployments).

### Estimating `a`

`â` is computed at setup, from the parsed model: the sum of the output sizes, in bytes, of all layers except constants (weights), inputs and outputs.
The parsed model is already reshaped to the declared input shape, so all sizes are known.

### Accuracy of the reservation

OpenVINO has no API for the memory a parsed or compiled model uses, so the reservation is an estimate and cannot be corrected while the query runs.
The reservation is a hard limit on what is reserved, not on what is used: if the estimate is too low, the worker exceeds `model_memory_in_bytes` by the difference.
- `â` can be too low (layout conversions, scratch space, buffers the compiled graph adds) or too high (OpenVINO reuses memory between layers).
- The repacked weights are assumed to be about `S`, which holds for FP32 weights.
  The worker compiles with `ACCURACY`, so FP16 or INT8 weights may be expanded to FP32, and the repacked weights become a multiple of `S`.

There is no safety factor: a factor would be a guess without data, would penalize the case we measured (FP32, within the budget), and would not cover FP16, where the error is a multiple of `S`, not a percentage.
F5 measures these cases and derives the repacked size from the weight types where needed.

## G3: no oversubscription

OpenVINO has two kinds of parallelism: streams run different inferences in parallel, and threads per stream split one inference across cores.
OpenVINO is built with `THREADING=SEQ` (`vcpkg/vcpkg-registry/ports/openvino/portfile.cmake`), so a stream always has exactly one thread.
With one thread per stream and a blocking `infer()`, every running stream thread has a NES thread sleeping on it, so at most `T` threads compute at any time, whatever `N` is.
The worker disables OpenVINO's thread pinning (`ov::hint::enable_cpu_pinning(false)` in `OpenVinoRuntime::compile`), so OpenVINO does not pin worker threads to one core.

`nes-inference/runtime/CMakeLists.txt` reads the threading of the OpenVINO package (`OpenVINOConfig.cmake`) and fails the configuration if it is not `SEQ`.

## G4: fewer copies and peaks

The serialized plan carries the payloads next to the operators, as protobuf `bytes`, each distinct payload once (`SerializableQueryPlan.modelPayloads`).
A reflected model holds only the position of its payload; reflector and unreflector reach the payload table through the `ReflectionContext`.
Payloads are the same if they share their buffers, which all copies of one registered model do.
Two `CREATE MODEL` statements for the same file are two models with two payloads.

Deserializing a plan moves operators into the plan instead of copying them, and decodes nothing, since there is no base64 any more.
The `K` operators of a model share one payload and one parsed model.
The deployment peak is no longer above the memory while running.

# Proof of Concept

Branch: [`poc-inference-memory-optimization`](https://github.com/nebulastream/nebulastream/tree/poc-inference-memory-optimization).
It implements the solution as described, in commits per step.

Measured on generated MLPs with `K = 3` operators of one registration in three `UNION` branches and `T = 8` worker threads; memory is the worker's growth over the same query without a model, in multiples of `S`.
Shared(`T`) is what `MEMORY` runs for these models (`S / â >= T`); for them `a` is negligible against `S`.

| | before | proof of concept |
|---|---|---|
| Copy, running | `K (2 + T) S + K T a`, measured `31.4 S` | `(2 + K T) S + K T a`, measured `26.1 S` |
| Shared(`T`), running | – | `(2 + K) S + K T a`, measured `5.0 S`, 1.7 to 1.8 times the throughput of Copy |
| model memory accounted | no | yes |
| query that does not fit | grows until the device runs out of memory | refused with the reason, at start or, for what the handler cannot check, at setup |

With a model budget of 512 MiB on the same model, Shared(`T`) stays within the budget while running and at the peak, and Copy is refused at deployment.
With iris, Copy is about three times faster than Shared, which gives `h ≈ 2 t` for iris; its copies cost almost no memory.

The generated MLPs come from the bench script that ran these measurements, which is not in the repo yet (see Open Questions).

Tests:
- `InferModelPhysicalOperatorTest`: every case under concurrent threads, the choice per mode and budget, a failed setup leaves other reservations intact, operators of one model share a reservation, two models used twice each add up per model, the lower bound equals what Shared(1) reserves for a model without intermediate results and skips models that running operators already hold, a received payload is not reserved twice.
- `InferenceRuntimeTest.ParsedModelIsFreedWithItsLastUser`: the parse cache does not keep a parsed model alive.
- `ModelMemoryReservationTest`; `ModelLoaderTest.PayloadSurvivesReflection` (two models used twice each give two payloads, a second model with the same bytes a third); `InferModelLogicalOperatorTest.DeserializedPayloadsKeepThePayloadReservation`.
- The systests `InferModelModes.test` (iris, inspections and MNIST in both modes with 1 and 4 worker threads) `InferModelFallback.test` (iris with 4 worker threads at a budget that holds Shared but not Copy: `THROUGHPUT` falls back) and `InferModelOverBudget.test` (iris at a budget below the lower bound fails with `ERROR 3003`).
- `nes-inference/tests/distributed.bats`: a worker whose budget is smaller than the payload refuses the plan in `StartQuery`, and the frontend's start fails with the reason.

The inference tests only build with `ENABLE_INFERENCE_TESTS=ON`, which CMake turns off when it does not find `ovc`.

# Summary

- P1, G1: an operator that shares its compiled model holds `S + N a` instead of `T (S + a)`; measured, the model memory of a query drops from `31.4 S` to `5.0 S`, at higher throughput for large models.
- P2, G2: model memory is accounted against its own budget from the moment a plan arrives, and a query that does not fit is refused with an error that names the budget, before the device runs out of memory; most refusals happen at start, the rest at setup.
  The budget bounds what is reserved; what is used stays within it as far as the estimates hold, which is verified for FP32 MLPs on x86 only.
- G3: inference computes on at most `T` threads, as long as OpenVINO is built with `THREADING=SEQ`, which CMake checks.
- P3, P4, G4: each model travels and is held once per plan, and the deployment peak equals the memory while running.

Not covered:
- Operators choose one at a time, so a query with several operators of a model, or with several models, can be refused under `THROUGHPUT` although a shared configuration fits (F1).
- Refusals that only setup can detect fail the query after its start (see "Plan receipt").
- Queries are served in arrival order, and queries of one model on a remote worker do not share it (F4).
- Memory used while gRPC receives a plan (NG7).
- Estimates for CNNs, FP16 and INT8 models, and ARM devices (NG9, F5).

# Future Work

- F1. Decide once per model and query, for all its operators (G1).
  An optimizer rule counts the operators per model and attaches `K` as a trait, as `DecideJoinTypesRule` attaches `JoinImplementationTypeTrait`; the worker adds `T` and the free budget.
  The choice becomes a pure function `choose(policy, costs, T, free budget) -> Copy | Shared(N)`, separate from reserving, with the policy (`THROUGHPUT`, `MEMORY`) and the decision (Copy, Shared(`N`)) as separate types; a later optimizer trait carries a decision.
- F2. Copy only while all copies fit in the last-level cache `L`: `K T (S + â) <= L`, instead of a fixed size (G1).
  Below `L` the copies cost no extra memory traffic and save `h`; above `L`, `t` grows with `S` and `h` becomes a small part of it.
- F3. Parse the model directly on the payload and compile one model for all operators of the same model in a plan: `2 S + N a` per model instead of `(2 + K) S + K N a` (G4).
- F4. A model registry on the worker (A4.3).
- F5. Measure the estimates on a CNN with large intermediate results and on an FP16 model, measure OpenVINO's fixed cost, and run the tests and the bench on ARM, including memory with `N > 1` (G2, G3, NG9).
  Measure several queries on one worker and a second query deployed onto a tight budget.
- F6. The optimizer chooses the configuration and places model operators (NG1, NG6).
  A model operator differs from other operators: its cost depends on its configuration and the target worker, operators of one model share memory, and the model has to be shipped to every worker that runs it.
  This needs its own design (issue to be linked).
  Its first steps are cheap: compute `â` at `CREATE MODEL`, where the importer already reads the IR back, and store it in `ImportedModel`; and report the model budget and what is reserved (an estimate, not usage) in `WorkerStatus`.
- F7. Identify a model by a digest of its content, computed once at `CREATE MODEL`, instead of by its buffer.
  One key would serve the payload table, the parse cache, the reservations, the registry (F4) and common subexpressions in the optimizer, and two registrations of one file would share their payload.
  The IR embeds the importer's temp path (and with it `TMPDIR`), so two conversions of one file differ in their bytes: the digest needs the path stripped at import, or a hash of the source file.
- F8. A second runtime (NG4) would move the cost model into the backend: the backend reports the fixed cost per model, the cost per copy and per shared stream, and the operator only chooses and reserves.
  The payload on the wire is documented as backend-defined; the reservation stays a counter of bytes.
  The lower bound that `SingleNodeWorker::startQuery` checks is specific to `MODEL_INFERENCE`; a second operator with memory outside the buffers (e.g. a UDF runtime) should turn it into a check every operator contributes to, not a second special case.

# Open Questions

- Whether the copy condition of F2 holds: why Shared(`T`) was faster than Copy for large MLPs is not measured; a likely reason is that `T` threads reading one copy of the weights cause less memory traffic than `T` threads reading `T` copies.
- The absolute value of `h`.
- Where the bench script and the model generator live, so that the measurements can be reproduced from the repo.
