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

#include <string>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Util/UnreflectionRegistry.hpp>

namespace NES
{

using AggregationLogicalFunctionUnreflectionRegistryReturnType = WindowAggregationLogicalFunction;

class AggregationLogicalFunctionUnreflectionRegistry : public UnreflectionRegistry<
                                                           AggregationLogicalFunctionUnreflectionRegistry,
                                                           std::string,
                                                           AggregationLogicalFunctionUnreflectionRegistryReturnType>
{
public:
    static AggregationLogicalFunctionUnreflectionRegistry& instance();
};

}
