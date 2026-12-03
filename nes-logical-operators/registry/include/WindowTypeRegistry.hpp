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

#pragma once

#include <array>
#include <expected>
#include <functional>
#include <string>
#include <vector>

#include <Types/NESType.hpp>
#include <Util/RuntimeRegistry.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Measures/TimeMeasure.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Value representation for SQL time intervals (e.g. `SIZE 5 SEC`, `ADVANCE BY 1 MIN`).
struct TimeInterval
{
    Windowing::TimeMeasure measure;
    bool operator==(const TimeInterval& other) const = default;
};

struct TimeIntervalNESType
{
    using ValueType = TimeInterval;
    bool operator==(const TimeIntervalNESType&) const = default;
};

[[nodiscard]] NESValue makeTimeIntervalValue(TimeInterval interval);

/// Result of constructing a unary window type (used in `WINDOW ...` clauses).
struct UnaryWindowDefinition
{
    Windowing::TimeBasedWindowType windowType;
    Windowing::UnboundTimeCharacteristic timeCharacteristic;
};

/// Result of constructing a binary join window type (used in `BINARY_WINDOW ...` clauses).
struct BinaryWindowDefinition
{
    Windowing::TimeBasedWindowType windowType;
    std::array<Windowing::UnboundTimeCharacteristic, 2> timeCharacteristics;
};

/// TypeTrait attached to `NESType`s that can be used inside unary `WINDOW` clauses.
struct UnaryWindowTypeTrait
{
    std::function<std::expected<UnaryWindowDefinition, Exception>(const NESValue&)> extractDefinition;
};

/// TypeTrait attached to `NESType`s that can be used inside binary join `WINDOW` clauses.
struct BinaryWindowTypeTrait
{
    std::function<std::expected<BinaryWindowDefinition, Exception>(const NESValue&)> extractDefinition;
};

/// Registry of unary window type constructors (e.g. `TUMBLING`, `SLIDING`, or plugin-defined windows).
/// Not exposed to the root SQL scope directly; injected into the `WINDOW` clause scope by `StatementBinder`.
class UnaryWindowTypeRegistry
    : public RuntimeRegistry<UnaryWindowTypeRegistry, std::string, NESTypeConstructor, /*CaseSensitive*/ false>
{
public:
    static constexpr bool EXPOSE_TO_SQL_SCOPE = false;

    static UnaryWindowTypeRegistry& instance();
    static NESTypeClass unaryWindowTypeClass();
    static std::vector<NamedNESParametrizedTypeClass> getParametrizedTypeClasses();
};

/// Registry of binary join window type constructors (e.g. `TUMBLING`, `SLIDING`, or plugin-defined join windows).
/// Not exposed to the root SQL scope directly; injected into the join `WINDOW` clause scope by `StatementBinder`.
class BinaryWindowTypeRegistry
    : public RuntimeRegistry<BinaryWindowTypeRegistry, std::string, NESTypeConstructor, /*CaseSensitive*/ false>
{
public:
    static constexpr bool EXPOSE_TO_SQL_SCOPE = false;

    static BinaryWindowTypeRegistry& instance();
    static NESTypeClass binaryWindowTypeClass();
    static std::vector<NamedNESParametrizedTypeClass> getParametrizedTypeClasses();
};

/// Built-in unary & binary time-based window type constructors.
struct BuiltinWindowTypeConstructors
{
    [[nodiscard]] static NESTypeConstructor makeUnaryTumbling();
    [[nodiscard]] static NESTypeConstructor makeUnarySliding();
    [[nodiscard]] static NESTypeConstructor makeBinaryTumbling();
    [[nodiscard]] static NESTypeConstructor makeBinarySliding();
};

}
