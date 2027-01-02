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

#include <utility>

#include <DataTypes/VarVal.hpp>
#include <val_bool.hpp>

namespace NES
{

/// Returns @param nullResult if @param isNull is true, and the result of @param evaluate otherwise.
/// Both must have the same data type. @param nullable is false if the input cannot be NULL, so that no branch is traced.
///
/// Both paths write to one variable and end in one return.
/// With a return in a traced branch, Nautilus does not find the point where the two paths merge and traces all code after it once per path.
/// The size of the compiled code then doubles with each such function in a query.
template <typename Evaluate>
VarVal evaluateUnlessNull(const bool nullable, const nautilus::val<bool>& isNull, VarVal nullResult, const Evaluate& evaluate)
{
    if (not nullable)
    {
        return evaluate();
    }
    VarVal result = std::move(nullResult);
    if (not isNull)
    {
        result = evaluate();
    }
    return result;
}

}
