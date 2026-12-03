---
title: "How to add an asynchronous operator"
weight: 30
---

# Overview
Asynchronous operators are a distinct kind of operators, that exist to interact with the external world without blocking worker threads
They have a LogicalOperator, but no PhysicalOperator implementation.
The optimizer decomposes each uninterrupted region of async `LogicalOperator` into a pair of `HandoffSink` and
`AsyncSource`, which are connected by a shared `HandoffChannel`.
Each async operator provides an implementation in terms of coroutines.
The optimizer in `AsyncOperatorDecompositionRule` fuses all coroutines of an uninterrupted region together to a graph, which then gets passed into the source.
Whenever a buffer reaches the `HandoffSink`, its stored in the channel.
On `Source::fillTupleBuffer`, the async source starts the execution of these fused coroutines for any new buffer.
It then emits new buffers, appending the obtained results to the input to the `HandoffSink`.

# Implementing an Async Operator
We will demonstrate how to implement an async operator with the `ASYNC_DELAY` operator.
The minimum to provide is a logical operator that extends `AsynchronousOperator` and implements the static `lowerToAsync` function,
which in turn returns something that fulfills the `AsyncOperatorConcept`.

## Logical Operator and Lowering
The operator takes besides a child operator a `value` and `millis` `LogicalFunction` as arguments.
Since async operators (currently) cannot be traced by nautilus, we provide a different mechanism to access input data via `AsyncInputAccessors`, which you obtain throught the `AsyncLoweringContext`.

```c++
AsyncOperator AsyncDelayLogicalOperator::lowerToAsync(const AsyncDelayLogicalOperator& op, AsyncLoweringContext& context)
{
    return AsyncDelayAsyncOperator{context.lower(op.value), context.lower(op.millis)};
}
```
You only need to register the lowerinmgg :```cmake```(for now)
You can only lower `FieldAccessLogicalFunction` or `ConstantLogicalFunction` for now.
Internally, these will be replaced either by access to a value stored in a buffer,
an awaitable result from another async operator, or a `RuntimeValue` which just contains any scalar datatype.

## Async Implementation
The concrete async operator implementation needs to implement a function `prepare`, which gets called for every input row.
It needs to return an `std::exepcted<std::unique_ptr<PreparedAsyncCall>, Exception>`.
You can use this function to validate the per-row input:

```c++
std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
AsyncDelayAsyncOperator::prepare(AsyncExecutionContext&, const AsyncInputValues& inputs) const
{
    auto value = valueInput(inputs);
    const auto millisValue = millisInput(inputs);
    const auto millis = checkedUnsignedIntegerOption(millisValue.view(), "ASYNC_DELAY millis");
    if (!millis)
    {
        return std::unexpected(millis.error());
    }
    const auto duration = CheckedSteadyDuration::create(*millis, "ASYNC_DELAY");
    if (!duration)
    {
        return std::unexpected(duration.error());
    }
    return std::unique_ptr<PreparedAsyncCall>{std::make_unique<PreparedDelayCall>(std::move(value), *duration)};
}
```
For now, returning an error here will fail the query fragment.

The prepared async call should contain the actual implementation of the async call:

```c++
class PreparedDelayCall final : public PreparedAsyncCall
{
public:
    PreparedDelayCall(RuntimeValue value, CheckedSteadyDuration duration) : value(std::move(value)), duration(duration) { }

    boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override
    {
#ifdef __clang_analyzer__
        const boost::asio::any_io_executor executor{};
#else
        const boost::asio::any_io_executor executor = co_await boost::asio::this_coro::executor;
#endif
        boost::asio::steady_timer timer{executor, duration.deadlineFromNow()};
        boost::system::error_code error; /// NOLINT(misc-include-cleaner) Declared by the public boost/system/error_code.hpp provider.
        co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, error));
        if (error == boost::asio::error::operation_aborted)
        {
            co_return std::unexpected(AsyncError::cancelled());
        }
        if (error)
        {
            co_return std::unexpected(AsyncError{.exception = IOError("ASYNC_DELAY timer failed: {}", error.message())});
        }
        co_return SharedRuntimeValues{value};
    }

private:
    RuntimeValue value;
    CheckedSteadyDuration duration;
};
```
**DO NOT THROW EXCEPTIONS INSIDE ASYNC OPERATORS**, instead return AsyncErrors.
AsyncError is like an `std::expected<T, Exception>` with an additional flag `retryable`.
It is false by default, and if a non-retryable error is returned, for now, the query fragment is cancelled.
If it is true, it is rescheduled for up to what `PreparedAsyncCall::getMaxRetries()` returns (default 0).

Note: Clangs static analyzer trips up over some aspects of boost asios coroutine implementation, so if you encounter any
related errors, `#ifdef __clang_analyzer` to skip problematic code sections.


