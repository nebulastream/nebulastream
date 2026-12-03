/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/
#include <AsyncDelayAsyncOperator.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <DataTypes/CheckedInteger.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/CheckedDeadline.hpp>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; warning is a false unused-header attribution.
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
struct ReflectedDelayConfiguration
{
    AsyncInputAccessor valueInput;
    AsyncInputAccessor millisInput;
};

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
}

AsyncDelayAsyncOperator::AsyncDelayAsyncOperator(AsyncInputAccessor value, AsyncInputAccessor millis)
    : valueInput(std::move(value)), millisInput(std::move(millis))
{
    PRECONDITION(!valueInput.getDataType().isType(DataType::Type::UNDEFINED), "ASYNC_DELAY value input type must be resolved");
    PRECONDITION(millisInput.getDataType().isInteger(), "ASYNC_DELAY expects an integer delay in milliseconds");
    PRECONDITION(!millisInput.getDataType().nullable, "ASYNC_DELAY expects a non-nullable delay in milliseconds");
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::string_view AsyncDelayAsyncOperator::getType() const
{
    return "AsyncDelay";
}

Schema<UnqualifiedUnboundField, Ordered> AsyncDelayAsyncOperator::getWrittenFields() const
{
    return {{Identifier::parse("value"), valueInput.getDataType()}};
}

Reflected Reflector<AsyncDelayAsyncOperator>::operator()(const AsyncDelayAsyncOperator& op, const ReflectionContext& context) const
{
    return context.reflect(ReflectedDelayConfiguration{.valueInput = op.valueInput, .millisInput = op.millisInput});
}

AsyncDelayAsyncOperator Unreflector<AsyncDelayAsyncOperator>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    auto configuration = context.unreflect<ReflectedDelayConfiguration>(data);
    if (configuration.valueInput.getDataType().isType(DataType::Type::UNDEFINED))
    {
        throw CannotDeserialize("ASYNC_DELAY value input type is unresolved");
    }
    if (!configuration.millisInput.getDataType().isInteger() || configuration.millisInput.getDataType().nullable)
    {
        throw CannotDeserialize("ASYNC_DELAY delay input must be a non-nullable integer");
    }
    return AsyncDelayAsyncOperator{std::move(configuration.valueInput), std::move(configuration.millisInput)};
}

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
}
