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

#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

/// Physical function that decodes JPEG bytes into raw 960x540 RGB bytes using TurboJPEG.
class JpegToRgb960x540PhysicalFunction final
{
public:
    explicit JpegToRgb960x540PhysicalFunction(PhysicalFunction childPhysicalFunction);
    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;

    /// NOLINTNEXTLINE(readability-identifier-naming)
    static PhysicalFunctionRegistryReturnType createJPEG_TO_RGB_960X540(PhysicalFunctionRegistryArguments arguments);

private:
    PhysicalFunction childPhysicalFunction;
};

static_assert(PhysicalFunctionConcept<JpegToRgb960x540PhysicalFunction>);

}
