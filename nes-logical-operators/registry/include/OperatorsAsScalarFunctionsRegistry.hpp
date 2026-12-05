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
#include <optional>
#include <string>
#include <vector>
#include <Functions/LogicalFunction.hpp>
#include <Functions/OperatorAsScalarFunction.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Util/RuntimeRegistry.hpp>

namespace NES
{
class OperatorsAsScalarFunctionsRegistry final
    : public RuntimeRegistry<OperatorsAsScalarFunctionsRegistry, std::string, OperatorAsScalarFunction, false>
{
public:
    static OperatorsAsScalarFunctionsRegistry& instance();
};

struct ConfiguredOperatorAsScalarFunction
{
    std::string name;
    OperatorAsScalarFunction definition;
    std::vector<LogicalFunction> arguments;
};

[[nodiscard]] std::optional<ConfiguredOperatorAsScalarFunction> findOperatorAsScalarFunction(const LogicalOperator& op);
}
