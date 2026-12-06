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
#include <OperatorsAsScalarFunctionsRegistry.hpp>

#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <Functions/LogicalFunction.hpp>
#include <Operators/LogicalOperatorFwd.hpp>

namespace NES
{
OperatorsAsScalarFunctionsRegistry& OperatorsAsScalarFunctionsRegistry::instance()
{
    static OperatorsAsScalarFunctionsRegistry registry;
    return registry;
}

std::optional<ConfiguredOperatorAsScalarFunction> findOperatorAsScalarFunction(const LogicalOperator& op)
{
    auto& registry = OperatorsAsScalarFunctionsRegistry::instance();
    for (const auto& name : registry.getRegisteredNames())
    {
        auto entry = registry.find(name);
        if (entry)
        {
            if (auto arguments = entry->getArgumentsFromOperator(op))
            {
                return ConfiguredOperatorAsScalarFunction{
                    .name = name, .definition = std::move(*entry), .arguments = std::move(*arguments)};
            }
        }
    }
    return std::nullopt;
}
}
