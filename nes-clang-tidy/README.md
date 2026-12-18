# Nautilus clang-tidy checks

These clang-tidy checks find C++ code that Nautilus traces incorrectly or inefficiently. All four come from bugs or trace
explosions we found in NebulaStream. The compiled code was wrong or much larger, while the interpreter was correct.

Nautilus identifies a traced operation by its *snapshot*: the return addresses on the stack, the `static_val` values and the set
of live traced values. When a second path reaches an operation with a snapshot it has already seen, tracing merges the paths
and assumes they continue the same way. Each check finds a pattern that breaks this assumption.

## Checks

| Check | Finds | Effect | Fix |
| --- | --- | --- | --- |
| `nautilus-jump-over-traced-destructor` | `break`, `return` or `goto` that leaves a scope with a local whose destructor traces an operation (e.g. `OwnedNautilusBuffer`), decided by a traced condition | wrong results: clang emits one destructor call for the jump and the normal end of the scope; tracing merges both paths there and loses one continuation (e.g. the loop back edge) | put the exit into the loop condition, or end the scope before the jump |
| `nautilus-loop-without-static-iteration` | a loop with a plain C++ condition (unrolled while tracing) whose body traces operations, without `nautilus::static_iterable` or a `static_val` counter | "Invalid trace ... constant loop", or a silently wrong merge, when two iterations end up with the same snapshot | iterate with `nautilus::static_iterable` or a `nautilus::static_val` counter |
| `nautilus-traced-branch-returns` | a function that returns different traced values from paths chosen by a traced condition | trace explosion: the paths keep different values alive, never merge again, and everything after the call is traced once per path (2^N for N calls) | assign one variable on every path and return it once |
| `nautilus-traced-branch-tail-collision` | both paths of a traced condition end in the same traced operation (after inlining) with different arguments ([nautilus#487](https://github.com/nebulastream/nautilus/issues/487)) | wrong results at host `-O1` and higher: the compiler merges the two calls into one call site, and tracing runs one path's arguments on both | choose the arguments first and call once, pass by value, or use separate functions |

`traced-branch-tail-collision` compares all paths of an `if` / `else if` / `else` chain pairwise: the compiler can merge the ends of
the first and the last path as well. It reports a pair only when the differing traced arguments exist before the branch. A value
computed in the branch, or a variable declared in it, is a new value on each path, so tracing does not merge the paths.

A condition is *traced* when its value is a `nautilus::val` (or holds one, like `VarVal`). A plain C++ condition is decided while
tracing, so each trace contains only one of its paths: the checks ignore it.

## How the checks were validated

- **Measurements in a standalone Nautilus program** (Nautilus `bee5f272`, clang 22, host `-O0` and `-O2`, backends `mlir` and `asmjit`).
  Every pattern the checks report gave wrong compiled results or an exploding trace there; every variant they accept was correct.
  This includes inlined wrappers, `nautilus::invoke`, operators, lambdas, captures, `std::function` and `void` calls.
- **Real bugs.** The checks report both known [nautilus#487](https://github.com/nebulastream/nautilus/issues/487) bugs: the NLJ probe before `c8b4d6ef72`, and the B-tree comparator before
  `54b7c7d77a`. They also report the `break` with an `OwnedNautilusBuffer` in an earlier version of the hash join null-fill.
- **Trace size on systests.** The `traced-branch-returns` findings on main were fixed one at a time and measured. Twelve of the
  thirteen measured findings reduce the trace. With six calls in one projection, `ABS` traces 3594 blocks instead of 219, and the
  same holds for six more functions. `PagedVectorRef::begin`, `findKey`, `findChain`, the slice cache and the input formatter also
  shrink join and aggregation pipelines (hash join probe 1207 → 103 blocks).
- **Tests.** `test/` holds one file per check. A line that must produce a warning ends with `// WARN`. The ctest test
  `nautilus-clang-tidy-checks` runs every file through clang-tidy and through the compiler plugin.

## Usage

The checks need the clang development files of the toolchain's clang (`sudo apt install libclang-22-dev`). Configure with:

```
cmake -DNES_NAUTILUS_LINT=ON ...
```

With this option:

- **Every compilation runs the checks.** The compiler plugin is added to all C++ targets, and findings appear as compiler warnings
  of the changed files. The extra time is about 0.5 % per file. It needs the build compiler to be the clang the plugin is built for
  (`/usr/bin/clang++-22`); `-DNES_NAUTILUS_LINT_COMPILER=OFF` switches this part off.
- **`tidy-nautilus`** runs only these checks, only on translation units that include a Nautilus header (about 410 of 910). It takes
  about 9 minutes with 8 jobs.
- **`tidy-nautilus-changed`** does the same for the translation units affected by the changes since `origin/main`: changed source
  files and files that include a changed header. It takes a few seconds per affected file.
- **clang-tidy directly:** `clang-tidy-22 --load=<build>/nes-clang-tidy/plugin/libNautilusTidy.so --checks='-*,nautilus-*' -p <build> <file>`

The tidy targets choose files with the dependencies Ninja recorded in the last build. Before a first build they check every file.

## Limits

- The checks decide from types and syntax. They cannot see runtime state. For example, a `PagedVectorRef` that holds a borrowed
  buffer is reported like one that owns its buffer, although only the owned buffer traces a destructor.
- `traced-branch-returns` cannot see how callers use the result. A result consumed right away merges again after the call
  (`ChainedHashMapRef::findOrCreateEntry`); the fix is harmless there.
- `traced-branch-tail-collision` cannot know what the compiler inlines. It assumes that a function with a visible body and without
  `noinline` can be inlined. Assignments at the end of both paths are not reported, because none of the measured cases went wrong.
- `loop-without-static-iteration` cannot know whether a function is ever traced. Test helpers that run directly are reported too.
- The compiler plugin works only with the exact clang version it was built against, and clangd does not load it.

These checks are not yet enabled in `.clang-tidy` or in CI. Main still has findings that need their own fixes first.
