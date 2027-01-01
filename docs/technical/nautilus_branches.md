# Branches in Traced Code

Nautilus compiles the `execute` methods of physical functions and the methods of physical operators.
It does not read their C++ source.
Instead, it runs the C++ code and records every operation on a nautilus value, such as a `VarVal` or a `nautilus::val<int64_t>`.
This record is the trace, and the compiled query consists of the code in the trace.
[Tracing in Nautilus](https://github.com/nebulastream/nautilus/blob/afd05d018f780bf072c66fed017f17a6b42c298d/docs/tracing.md) describes the mechanism.

How a branch on a nautilus value is written decides whether nautilus traces the code after the branch once, or once per outcome of the branch.
This document explains why, and how to write a branch so that the code after it is traced once.

## Paths

The outcome of a branch on a nautilus value, such as `if (when.execute(record, arena))`, is only known when the compiled query runs.
So while tracing, nautilus runs the code once for each outcome.
A path is one such run, with one outcome at every branch that it passes.
If nautilus traced every path to its end, n branches in a row would make 2^n paths, and the compiled code would contain everything after the branches 2^n times.

## Merging Paths

Nautilus stops tracing a path where the path reaches a point that an earlier path has already traced.
From there, both paths continue with the code that the earlier path traced, so the two paths merge.
Two paths are at the same point only if all of the following hold:

- They perform an operation at the same place in the C++ code, reached through the same calls.
- Every `static_val` has the same value on both paths. This is how nautilus tells the iterations of a `nautilus::static_iterable` loop apart.
- The same traced variables are alive on both paths.

A traced variable is a nautilus value object in the C++ code, such as a local `VarVal`.
It is alive from its construction to its destruction.
Assigning to it keeps it the same variable, while every new nautilus value object, such as the value that a function returns, is a new variable.

## Returning from a Branch

A function that returns from inside a branch returns a different variable on every path:

```cpp
/// The paths never merge.
if (condition)
{
    return a.execute(record, arena);
}
return b.execute(record, arena);
```

The caller usually writes the returned value into the record, which stays alive until the pipeline is done with the record.
So the paths never have the same traced variables alive again, and nautilus traces everything after the function once per path.
Every further such function in the pipeline multiplies the trace of everything after it by its number of outcomes.
For two functions with two outcomes each, C1 and C2:

```
      return from a branch       one result variable

           C1                            C1
         /    \                         /  \
       C2      C2                       \  /
      /  \    /  \                       C2
    rest rest rest rest                 /  \
                                        \  /
                                        rest
```

For seven Conditional SUMs in one tumbling window (asmjit backend),
returning from the branches traces 8,827 blocks and compiles in 10.4 s,
and one result variable traces 154 blocks and compiles in 40 ms.

## One Result Variable

Declare the result before the branch, assign to it in every branch, and return it after the branch:

```cpp
/// The paths merge after the if.
auto result = createNautilusNullValue(resultType.type);
if (condition)
{
    result = a.execute(record, arena);
}
else
{
    result = b.execute(record, arena);
}
return result;
```

Every path leaves the branch with the same variable `result` alive, so the paths merge right after the branch.
The initial value is never returned, because every path assigns `result`.
`createNautilusNullValue` creates a placeholder of the right type, because `VarVal` does not allow an assignment to change its type.

In a `nautilus::static_iterable` loop, assign the result and `break` instead of returning.
Once the loop ends, its `static_val` is gone, so the paths that left the loop in different iterations are at the same point again.
A plain C++ variable, such as a `bool` that records whether a branch matched, may decide what happens after the loop.
Nautilus runs the C++ code once per path, so the variable holds the outcome of that path, and it is not a traced variable.

## Explicit Control Flow

One result variable makes the paths merge, but nautilus still runs the function again for every outcome of a branch, and each run repeats the C++ code up to that branch.
The constructs in `nautilus/control_flow.hpp` avoid this.
They receive the condition and the arms as separate lambdas, so nautilus runs each lambda once and continues after the construct:

```cpp
auto result = createNautilusNullValue(resultType.type);
nautilus::If(
    condition.execute(record, arena).isTrue(),
    [&] { result = a.execute(record, arena); },
    [&] { result = b.execute(record, arena); });
return result;
```

| Native C++ on a nautilus value         | Explicit construct                                          |
|----------------------------------------|-------------------------------------------------------------|
| `if (c) {...} else {...}`              | `nautilus::If(c, [&] {...}, [&] {...})`                     |
| `while (c) {...}`                      | `nautilus::While([&] { return c; }, [&] {...})`             |
| `for (val<uint64_t> i = 0; i < n; ++i)` | `nautilus::For(0, n, [&](const auto& i) {...})`            |
| `for (const auto entry : hashMap)`     | `nautilus::ForEach(hashMap, [&](const auto& entry) {...})`  |
| `break`, `continue`                    | `nautilus::Break()`, `nautilus::Continue()`                 |

Traced operators and functions use the explicit constructs for branches on nautilus values.
Branches on plain C++ values, such as `isNullable()` or a `nautilus::static_iterable` loop, remain native C++, because nautilus never sees them.

`If` takes a `nautilus::val<bool>`.
`VarVal::isTrue()` returns it: true, if the value is neither null nor zero.
The conversion of a `VarVal` to `bool`, as in `if (varVal)`, traces a native branch.

A condition can combine a plain `bool` with a nautilus value.
If the plain part already decides the condition, nautilus compiles only the arm that runs, without a branch:

```cpp
/// No branch in the compiled code, if the value is not nullable.
nautilus::If(value.isNullable() and value.isNull(), [&] { writeNull(); }, [&] { writeValue(); });
```

Nautilus still traces both arms, so an arm that is only valid for one value of the `bool` needs a native `if` on it.

[Control Flow in Nautilus](https://github.com/nebulastream/nautilus/blob/afd05d018f780bf072c66fed017f17a6b42c298d/docs/control-flow.md) describes all constructs.

### Rules for the Lambdas

**A nautilus value that is created in a lambda must not outlive it.**
Otherwise, tracing fails with `NAUT-T004`.
Declare the variable before the construct and assign to it in the lambda.
This also holds for values in containers.
`Record::write` stores a new value in the record, so an operator that runs its child in an arm passes a copy of the record, as `SelectionPhysicalOperator::execute` does:

```cpp
auto selectedRecord = record;
executeChild(ctx, selectedRecord);
```

**`return` leaves only the lambda.**
Put the code after an early return into the other arm, or into the arm of the inverted condition.

**Plain C++ state must not depend on the arm.**
While tracing, nautilus runs both arms one after the other, so after the construct a plain C++ variable holds what the last arm assigned.
In the interpreter only one arm runs.
The nullability of a `VarVal` is such state: all arms must assign equally nullable values to `result`.
If an arm does not assign it, the initial value must be as nullable as well.

**Do not mix native branches on nautilus values with the constructs.**
A function that contains both fails with `NAUT-T010`, no matter whether the native branch is in a lambda or next to a construct.
This includes the operators that run in the same pipeline, because nautilus traces them as one function.

### Leaving the Pipeline Early

`nautilus::Return()` in an arm leaves the whole function that nautilus compiles, so nothing that follows in the pipeline runs, including `close`.
`ScanPhysicalOperator::rawScan` uses it if `indexBuffer` reports that the task has to be repeated:

```cpp
nautilus::If(
    not inputFormatterBufferRef->indexBuffer(recordBuffer, executionCtx.pipelineMemoryProvider.arena),
    [&]
    {
        executionCtx.repeatTask(recordBuffer);
        nautilus::Return();
    });
```

`Return`, `Break` and `Continue` leave the lambda with a C++ exception, so the lambda must not be `noexcept`, and a `catch (...)` around it must rethrow.

## Declaring What a Called Function Does

Traced code calls C++ functions with `nautilus::invoke`.
Nautilus does not see what such a function does, so it assumes that the function may throw, and that it reads and writes any memory.
A declaration rules this out:

```cpp
nautilus::invoke<nautilus::readonly, nautilus::no_throw>(getTotalNumberOfRecordsProxy, pagedVectorBuffer.asArg());
```

| Declaration    | The function                                                            | Example                                    |
|----------------|-------------------------------------------------------------------------|--------------------------------------------|
| `no_throw`     | never throws, so the call needs no exception handling                   | setting the metadata of a `TupleBuffer`    |
| `readonly`     | writes no memory, so nautilus may merge equal calls without a write in between | reading the metadata of a `TupleBuffer` |
| `pure`         | neither reads nor writes memory, so nautilus may also move the call out of a loop | the year of a timestamp          |
| `arg_mem_only` | accesses only memory that its pointer arguments point to                | hashing the bytes of a `VARSIZED` value    |

Nautilus merges, moves or drops a call only if it is declared `no_throw` as well.

**A wrong declaration is undefined behavior.** If in doubt, declare less:

- A function that allocates memory or a buffer throws if there is none left, so it is not `no_throw`.
  `INVARIANT` and `PRECONDITION` terminate the process and do not throw.
- Copying a `TupleBuffer` writes to its reference counter, so a function that does so is not `readonly`.
  This includes `loadChildBuffer` and `ChainedHashMap::load`. `TupleBuffer::withChildBuffer` and `PagedVector::load` do not copy it.
- A function that follows a pointer in the memory of its argument, such as the control block of a `TupleBuffer`, is not `arg_mem_only`.

The nautilus option `engine.checkDeclarations=true` checks the declarations at runtime with the AsmJit and TBC backends.
It finds a `no_throw` function that throws, and a `pure` or `readonly` function that returns something else when it is called twice.
It does not find a `readonly` function that writes to memory.
