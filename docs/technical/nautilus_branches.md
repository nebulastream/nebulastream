# Branches in Traced Code

Nautilus compiles the `execute` methods of physical functions and the methods of physical operators.
It does not read their C++ source.
Instead, it runs the C++ code and records every operation on a nautilus value, such as a `VarVal` or a `nautilus::val<int64_t>`.
This record is the trace, and the compiled query consists of the code in the trace.
[Tracing in Nautilus](https://github.com/nebulastream/nautilus/blob/bee5f2723c63a815e40c85f3fa81a7a96399ed28/docs/tracing.md) describes the mechanism.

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

In a `nautilus::static_iterable` loop, assign the result and `break` instead of returning, as `ConditionalPhysicalFunction::execute` does.
Once the loop ends, its `static_val` is gone, so the paths that left the loop in different iterations are at the same point again.
A plain C++ variable, such as a `bool` that records whether a branch matched, may decide what happens after the loop.
Nautilus runs the C++ code once per path, so the variable holds the outcome of that path, and it is not a traced variable.
