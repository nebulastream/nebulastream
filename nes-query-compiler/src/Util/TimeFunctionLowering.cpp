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

#include <Util/TimeFunctionLowering.hpp>

#include <memory>
#include <variant>

#include <Functions/FunctionProvider.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Util/Overloaded.hpp>
#include <Watermark/TimeFunction.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>

namespace NES
{

std::unique_ptr<TimeFunction>
lowerTimeFunction(const Windowing::BoundTimeCharacteristic& timeCharacteristic, const FieldMappingTrait& fieldMapping)
{
    return std::visit(
        Overloaded{
            [](const Windowing::IngestionTimeCharacteristic&) -> std::unique_ptr<TimeFunction>
            { return std::make_unique<IngestionTimeFunction>(); },
            [&fieldMapping](const Windowing::BoundEventTimeCharacteristic& eventTime) -> std::unique_ptr<TimeFunction>
            {
                return std::make_unique<EventTimeFunction>(
                    QueryCompilation::FunctionProvider::lowerFunction(eventTime.field, fieldMapping), eventTime.unit);
            }},
        timeCharacteristic);
}

}
