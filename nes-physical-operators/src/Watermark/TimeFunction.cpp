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

#include <Watermark/TimeFunction.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <DataTypes/TimeUnit.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Overloaded.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <fmt/format.h>
#include <ExecutionContext.hpp>
#include <val.hpp>

namespace NES
{

std::unique_ptr<TimeFunction> TimeFunction::create(const Windowing::BoundTimeCharacteristic& timeCharacteristic)
{
    return std::visit(
        Overloaded{
            [](const Windowing::IngestionTimeCharacteristic&) -> std::unique_ptr<TimeFunction>
            { return std::make_unique<IngestionTimeFunction>(); },
            [](const Windowing::BoundEventTimeCharacteristic& eventTime) -> std::unique_ptr<TimeFunction>
            {
                return std::make_unique<EventTimeFunction>(
                    FieldAccessPhysicalFunction{eventTime.field->getField().getLastName()}, eventTime.unit);
            }},
        timeCharacteristic);
}

void EventTimeFunction::open(ExecutionContext&, RecordBuffer&) const
{
    /// nop
}

EventTimeFunction::EventTimeFunction(PhysicalFunction timestampFunction, const Windowing::TimeUnit& unit)
    : unit(unit), timestampFunction(std::move(timestampFunction))
{
}

nautilus::val<Timestamp> EventTimeFunction::getTs(ExecutionContext& ctx, Record& record) const
{
    const auto ts = this->timestampFunction.execute(record, ctx.pipelineMemoryProvider.arena).getRawValueAs<nautilus::val<uint64_t>>();
    const auto timeMultiplier = nautilus::val<uint64_t>(unit.getMillisecondsConversionMultiplier());
    const auto tsInMs = nautilus::val<Timestamp>(ts * timeMultiplier);
    ctx.currentTs = tsInMs;
    return tsInMs;
}

void IngestionTimeFunction::open(ExecutionContext& ctx, RecordBuffer& buffer) const
{
    ctx.currentTs = buffer.getCreatingTs();
}

nautilus::val<Timestamp> IngestionTimeFunction::getTs(ExecutionContext& ctx, Record&) const
{
    return ctx.currentTs;
}

std::string EventTimeFunction::describe() const
{
    constexpr std::array<std::pair<uint64_t, std::string_view>, 5> units{
        {{1, "ms"}, {1000, "s"}, {60000, "min"}, {3600000, "h"}, {86400000, "d"}}};
    const auto multiplier = unit.getMillisecondsConversionMultiplier();
    const auto* const known = std::ranges::find(units, multiplier, &std::pair<uint64_t, std::string_view>::first);
    if (known != units.end())
    {
        return fmt::format("{} in {}", timestampFunction.describe(), known->second);
    }
    return fmt::format("{} in {} ms", timestampFunction.describe(), multiplier);
}

std::string IngestionTimeFunction::describe() const
{
    return "ingestion time";
}

}
