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

#include <WindowTypeRegistry.hpp>

#include <expected>
#include <string_view>
#include <utility>
#include <vector>

#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Types/NESType.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Types/SlidingWindow.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <WindowTypes/Types/TumblingWindow.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
std::expected<TypedLogicalFunction<UnboundFieldAccessLogicalFunction>, Exception>
extractTimestampField(const NESValue& val, const std::string_view windowKind)
{
    if (const auto* fn = val.tryGetAs<LogicalFunction>())
    {
        if (const auto unbound = fn->tryGetAs<UnboundFieldAccessLogicalFunction>())
        {
            return *unbound;
        }
    }
    return std::unexpected{InvalidQuerySyntax("{} window timestamp argument must be a field identifier", windowKind)};
}

struct UnaryTumblingWindowNESType
{
    bool operator==(const UnaryTumblingWindowNESType&) const = default;

    [[nodiscard]] static std::expected<UnaryWindowDefinition, Exception> construct(const NESValueParameters& params)
    {
        if (params.isNamed())
        {
            return std::unexpected{InvalidQuerySyntax("TUMBLING window does not accept named arguments")};
        }
        if (params.size() == 1)
        {
            const auto arg0 = params.at(0).value();
            const auto* sizePtr = arg0.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("TUMBLING(interval) expects a time interval")};
            }
            return UnaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::TumblingWindow{sizePtr->measure}},
                .timeCharacteristic = Windowing::IngestionTimeCharacteristic{}};
        }
        if (params.size() == 2)
        {
            auto tsExp = extractTimestampField(params.at(0).value(), "Unary TUMBLING");
            if (!tsExp.has_value())
            {
                return std::unexpected{tsExp.error()};
            }
            const auto arg1 = params.at(1).value();
            const auto* sizePtr = arg1.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("TUMBLING(timestamp, interval) expects a time interval")};
            }
            return UnaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::TumblingWindow{sizePtr->measure}},
                .timeCharacteristic = Windowing::UnboundEventTimeCharacteristic{.field = *tsExp}};
        }
        return std::unexpected{
            InvalidQuerySyntax("Unary TUMBLING window expects 1 or 2 arguments, got {}", params.size())};
    }
};

struct UnarySlidingWindowNESType
{
    bool operator==(const UnarySlidingWindowNESType&) const = default;

    [[nodiscard]] static std::expected<UnaryWindowDefinition, Exception> construct(const NESValueParameters& params)
    {
        if (params.isNamed())
        {
            return std::unexpected{InvalidQuerySyntax("SLIDING window does not accept named arguments")};
        }
        if (params.size() == 2)
        {
            const auto arg0 = params.at(0).value();
            const auto arg1 = params.at(1).value();
            const auto* sizePtr = arg0.tryGetAs<TimeInterval>();
            const auto* slidePtr = arg1.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr || slidePtr == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("SLIDING(size, advance) expects two time intervals")};
            }
            return UnaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::SlidingWindow(sizePtr->measure, slidePtr->measure)},
                .timeCharacteristic = Windowing::IngestionTimeCharacteristic{}};
        }
        if (params.size() == 3)
        {
            auto tsExp = extractTimestampField(params.at(0).value(), "Unary SLIDING");
            if (!tsExp.has_value())
            {
                return std::unexpected{tsExp.error()};
            }
            const auto arg1 = params.at(1).value();
            const auto arg2 = params.at(2).value();
            const auto* sizePtr = arg1.tryGetAs<TimeInterval>();
            const auto* slidePtr = arg2.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr || slidePtr == nullptr)
            {
                return std::unexpected{
                    InvalidQuerySyntax("SLIDING(timestamp, size, advance) expects two time intervals")};
            }
            return UnaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::SlidingWindow(sizePtr->measure, slidePtr->measure)},
                .timeCharacteristic = Windowing::UnboundEventTimeCharacteristic{.field = *tsExp}};
        }
        return std::unexpected{
            InvalidQuerySyntax("Unary SLIDING window expects 2 or 3 arguments, got {}", params.size())};
    }
};

struct BinaryTumblingWindowNESType
{
    bool operator==(const BinaryTumblingWindowNESType&) const = default;

    [[nodiscard]] static std::expected<BinaryWindowDefinition, Exception> construct(const NESValueParameters& params)
    {
        if (params.isNamed())
        {
            return std::unexpected{InvalidQuerySyntax("Join TUMBLING window does not accept named arguments")};
        }
        if (params.size() == 1)
        {
            const auto arg0 = params.at(0).value();
            const auto* sizePtr = arg0.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("BINARY_WINDOW TUMBLING(interval) expects a time interval")};
            }
            return BinaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::TumblingWindow{sizePtr->measure}},
                .timeCharacteristics
                = {Windowing::IngestionTimeCharacteristic{}, Windowing::IngestionTimeCharacteristic{}}};
        }
        if (params.size() == 3)
        {
            auto leftTsExp = extractTimestampField(params.at(0).value(), "Binary TUMBLING");
            if (!leftTsExp.has_value())
            {
                return std::unexpected{leftTsExp.error()};
            }
            auto rightTsExp = extractTimestampField(params.at(1).value(), "Binary TUMBLING");
            if (!rightTsExp.has_value())
            {
                return std::unexpected{rightTsExp.error()};
            }
            const auto arg2 = params.at(2).value();
            const auto* sizePtr = arg2.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr)
            {
                return std::unexpected{
                    InvalidQuerySyntax("BINARY_WINDOW TUMBLING(ts1, ts2, interval) expects a time interval")};
            }
            return BinaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::TumblingWindow{sizePtr->measure}},
                .timeCharacteristics = {
                    Windowing::UnboundEventTimeCharacteristic{.field = *leftTsExp},
                    Windowing::UnboundEventTimeCharacteristic{.field = *rightTsExp}}};
        }
        return std::unexpected{
            InvalidQuerySyntax("Join TUMBLING window expects 1 or 3 arguments, got {}", params.size())};
    }
};

struct BinarySlidingWindowNESType
{
    bool operator==(const BinarySlidingWindowNESType&) const = default;

    [[nodiscard]] static std::expected<BinaryWindowDefinition, Exception> construct(const NESValueParameters& params)
    {
        if (params.isNamed())
        {
            return std::unexpected{InvalidQuerySyntax("Join SLIDING window does not accept named arguments")};
        }
        if (params.size() == 2)
        {
            const auto arg0 = params.at(0).value();
            const auto arg1 = params.at(1).value();
            const auto* sizePtr = arg0.tryGetAs<TimeInterval>();
            const auto* slidePtr = arg1.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr || slidePtr == nullptr)
            {
                return std::unexpected{
                    InvalidQuerySyntax("BINARY_WINDOW SLIDING(size, advance) expects two time intervals")};
            }
            return BinaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::SlidingWindow(sizePtr->measure, slidePtr->measure)},
                .timeCharacteristics
                = {Windowing::IngestionTimeCharacteristic{}, Windowing::IngestionTimeCharacteristic{}}};
        }
        if (params.size() == 4)
        {
            auto leftTsExp = extractTimestampField(params.at(0).value(), "Binary SLIDING");
            if (!leftTsExp.has_value())
            {
                return std::unexpected{leftTsExp.error()};
            }
            auto rightTsExp = extractTimestampField(params.at(1).value(), "Binary SLIDING");
            if (!rightTsExp.has_value())
            {
                return std::unexpected{rightTsExp.error()};
            }
            const auto arg2 = params.at(2).value();
            const auto arg3 = params.at(3).value();
            const auto* sizePtr = arg2.tryGetAs<TimeInterval>();
            const auto* slidePtr = arg3.tryGetAs<TimeInterval>();
            if (sizePtr == nullptr || slidePtr == nullptr)
            {
                return std::unexpected{
                    InvalidQuerySyntax("BINARY_WINDOW SLIDING(ts1, ts2, size, advance) expects two time intervals")};
            }
            return BinaryWindowDefinition{
                .windowType = Windowing::TimeBasedWindowType{Windowing::SlidingWindow(sizePtr->measure, slidePtr->measure)},
                .timeCharacteristics = {
                    Windowing::UnboundEventTimeCharacteristic{.field = *leftTsExp},
                    Windowing::UnboundEventTimeCharacteristic{.field = *rightTsExp}}};
        }
        return std::unexpected{
            InvalidQuerySyntax("Join SLIDING window expects 2 or 4 arguments, got {}", params.size())};
    }
};

template <NESTypeConcept WindowNESType, typename TraitT, typename DefT>
struct NullaryWindowTypeConstructorImpl
{
    NESType cachedType;

    NullaryWindowTypeConstructorImpl()
        : cachedType(
            NESType{WindowNESType{}}.withTypeTrait(TraitT{
                .extractDefinition = [](const NESValue& value) -> std::expected<DefT, Exception>
                {
                    if (const auto* def = value.tryGetAs<DefT>())
                    {
                        return *def;
                    }
                    return std::unexpected{InvalidQuerySyntax("Window value does not carry expected window definition")};
                }}))
    {
    }

    [[nodiscard]] static ExpectedNESTypeArguments getExpectedArguments() { return ExpectedNESTypeArguments{}; }

    [[nodiscard]] std::expected<NESType, Exception> instantiate(const NESTypeParameters& params) const
    {
        if (!params.empty())
        {
            return std::unexpected{
                TypeInferenceException("Window type constructor expects 0 type arguments, but got {}", params.size())};
        }
        return cachedType;
    }

    bool operator==(const NullaryWindowTypeConstructorImpl& other) const { return cachedType == other.cachedType; }
};

template <NESTypeConcept WindowNESType, typename TraitT, typename DefT>
struct NullaryWindowTypeConstructor
{
    NESTypeConstructor underlying;

    NullaryWindowTypeConstructor()
        : underlying(NESTypeConstructor{NullaryWindowTypeConstructorImpl<WindowNESType, TraitT, DefT>{}})
    {
    }

    [[nodiscard]] const NESTypeConstructor& getRegistryEntry() const noexcept { return underlying; }

    [[nodiscard]] static ExpectedNESTypeArguments getExpectedArguments() { return ExpectedNESTypeArguments{}; }

    [[nodiscard]] std::expected<NESType, Exception> instantiate(const NESTypeParameters& params) const
    {
        return underlying.instantiate(params);
    }

    bool operator==(const NullaryWindowTypeConstructor& other) const { return underlying == other.underlying; }
};
}

NESValue makeTimeIntervalValue(const TimeInterval interval)
{
    static const NESType intervalType{TimeIntervalNESType{}};
    return NESValue::create(intervalType, interval);
}

UnaryWindowTypeRegistry& UnaryWindowTypeRegistry::instance()
{
    static UnaryWindowTypeRegistry inst;
    return inst;
}

NESTypeClass UnaryWindowTypeRegistry::unaryWindowTypeClass()
{
    return NESTypeClass::forTypeTrait<UnaryWindowTypeTrait>();
}

std::vector<NamedNESParametrizedTypeClass> UnaryWindowTypeRegistry::getParametrizedTypeClasses()
{
    return {NamedNESParametrizedTypeClass::constant(QualifiedIdentifier::parse("UnaryWindowType"), unaryWindowTypeClass())};
}

BinaryWindowTypeRegistry& BinaryWindowTypeRegistry::instance()
{
    static BinaryWindowTypeRegistry inst;
    return inst;
}

NESTypeClass BinaryWindowTypeRegistry::binaryWindowTypeClass()
{
    return NESTypeClass::forTypeTrait<BinaryWindowTypeTrait>();
}

std::vector<NamedNESParametrizedTypeClass> BinaryWindowTypeRegistry::getParametrizedTypeClasses()
{
    return {NamedNESParametrizedTypeClass::constant(QualifiedIdentifier::parse("BinaryWindowType"), binaryWindowTypeClass())};
}

NESTypeConstructor BuiltinWindowTypeConstructors::makeUnaryTumbling()
{
    return NESTypeConstructor{NullaryWindowTypeConstructor<UnaryTumblingWindowNESType, UnaryWindowTypeTrait, UnaryWindowDefinition>{}};
}

NESTypeConstructor BuiltinWindowTypeConstructors::makeUnarySliding()
{
    return NESTypeConstructor{NullaryWindowTypeConstructor<UnarySlidingWindowNESType, UnaryWindowTypeTrait, UnaryWindowDefinition>{}};
}

NESTypeConstructor BuiltinWindowTypeConstructors::makeBinaryTumbling()
{
    return NESTypeConstructor{
        NullaryWindowTypeConstructor<BinaryTumblingWindowNESType, BinaryWindowTypeTrait, BinaryWindowDefinition>{}};
}

NESTypeConstructor BuiltinWindowTypeConstructors::makeBinarySliding()
{
    return NESTypeConstructor{NullaryWindowTypeConstructor<BinarySlidingWindowNESType, BinaryWindowTypeTrait, BinaryWindowDefinition>{}};
}

}
