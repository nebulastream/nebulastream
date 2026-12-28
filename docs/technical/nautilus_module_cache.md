# Reusing Compiled Pipelines

Compiling a pipeline with nautilus takes tens of milliseconds, almost all of it in MLIR and LLVM.
Many pipelines are compiled again and again: a query that is started a second time, the same query on another source, or the pipelines that queries have in common.
NebulaStream therefore builds nautilus with its [cache plugin](https://github.com/nebulastream/nautilus/blob/63191df2c7acf120bc0f4aa1eb315854ea8008bc/docs/cache-plugin.md), which lets a pipeline reuse the compiled code of an earlier one with equal code.

## How It Works

The query compiler of a worker keeps one nautilus engine for all queries (`NautilusEngineProvider`), and the engine keeps the code it compiled in memory.
A pipeline is always traced, which is cheap and tells exactly what its code is.
If the trace equals that of an earlier pipeline, the pipeline reuses the compiled code of that one.
Only the addresses in the trace may differ, for example those of the operator handlers, which are new objects each time a query is started.
Nautilus links the stored code again with the addresses of the new pipeline (`engine.cache.relink`), which takes less than a millisecond.
There is no key to maintain, and a changed query can never run outdated code.

Queries that dump their intermediate representation get an engine of their own, because code that is taken over would not be dumped.

| Worker option (`worker.default_query_execution.`) | Default | Meaning |
|---|---|---|
| `nautilus_cache` | `true` | Reuse compiled code within the worker. `false`: each pipeline has its own engine. |
| `nautilus_cache_directory` | empty | Also store the native code in this directory, for a restarted or updated worker. Only supported on Linux (x86-64 and AArch64). |

The worker executes the code that it finds in the directory, so only its user may have access to it.
Nautilus creates it accordingly, and ignores a directory that is open to others.
Code in the directory is found by its trace, not by the build that stored it, so another build of NebulaStream can use it too.
A new version of nautilus or LLVM, or another type of CPU, does not find it and compiles again.
This only works with the MLIR backend, which NebulaStream uses, and on Linux. Otherwise, only pipelines with equal addresses share their code.
The limits of the cache are options of nautilus, which can be set with `NAUTILUS_OPTIONS`: `engine.cache.memoryEntries` (1024 modules), `engine.cache.memoryBytes` (256 MiB) and `engine.cache.maxBytes` (1 GiB on disk).

## Reuse Between CI Runs

The systests of the CI use a directory as well (`build_and_test.yml`), so that they do not compile the same pipelines in every run:
- The scheduled nightly on `main` compiles everything from scratch and saves the directory in the GitHub Actions cache, one for each build configuration and type of CPU.
- The CI of a pull request starts with the directory of the latest nightly, and only compiles pipelines whose code the pull request changed. It never saves the directory: it contains code that other runs execute.
- The jobs on x64 and arm64 do this. The clean build does not, like it does not use the compiler cache either.

The summary of a CI job shows how many pipelines it compiled and how many reused code, from the directory or from an earlier pipeline of the same worker.
Even without a change, some pipelines are compiled again: the `source-node` of the default systest cluster only has room for two operators, so where the operators of a query run, and thus which pipelines it has, depends on the queries that run at the same time.

## Writing Operators That Can Be Reused

Two pipelines only have equal code if their traces differ in nothing but addresses.
A trace that contains another value that belongs to one query alone still works, but no other pipeline can ever use its code.

**Addresses of C++ objects** need no special care: nautilus replaces them when it links the code again.

```cpp
nautilus::invoke(proxy, nautilus::val<InputFormatIndexer*>(indexer.get()));
```

Do not convert an address to an integer while tracing, because nautilus treats the result like any other number.

**Ids.** The ids of operators, handlers, pipelines and queries come from global counters, so they differ from query to query.
Use `ExecutionContext::getGlobalOperatorHandler()` for a handler, and read other ids from the execution context at runtime.

To see whether a pipeline was reused, set the log level to `DEBUG`: the compilation statistics of each pipeline contain `cache.level`.
It is `L2` for code that was linked again, from memory or from the directory, `L0` for code that is shared as it is because even the addresses are equal, and `miss` for a pipeline that was compiled.
`NAUTILUS_STATISTICS_FILE` writes the same statistics to a file.
