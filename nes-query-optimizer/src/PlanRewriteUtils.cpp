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
#include <PlanRewriteUtils.hpp>

#include <algorithm>
#include <unordered_map>
#include <vector>

#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Schema/Field.hpp>

namespace NES
{
namespace
{
LogicalFunction replaceFieldAccessesImpl(
    const LogicalFunction& function,
    const std::unordered_map<Field, Field>& fields,
    std::unordered_map<LogicalFunction, LogicalFunction>& memo)
{
    if (const auto cached = memo.find(function); cached != memo.end())
    {
        return cached->second;
    }

    if (const auto fieldAccessFunction = function.tryGetAs<FieldAccessLogicalFunction>())
    {
        const auto field = fieldAccessFunction.value()->getField();
        LogicalFunction rewritten = function;
        if (const auto it = fields.find(field); it != fields.end())
        {
            rewritten = FieldAccessLogicalFunction{it->second};
        }
        memo.emplace(function, rewritten);
        return rewritten;
    }

    const auto children = function.getChildren();
    std::vector<LogicalFunction> newChildren;
    newChildren.reserve(children.size());
    for (const auto& child : children)
    {
        newChildren.emplace_back(replaceFieldAccessesImpl(child, fields, memo));
    }

    LogicalFunction rewritten = std::ranges::equal(children, newChildren) ? function : function.withChildren(newChildren);
    memo.emplace(function, rewritten);
    return rewritten;
}
}

LogicalFunction replaceFieldAccesses(const LogicalFunction& function, const std::unordered_map<Field, Field>& fields)
{
    if (fields.empty())
    {
        return function;
    }
    std::unordered_map<LogicalFunction, LogicalFunction> memo;
    return replaceFieldAccessesImpl(function, fields, memo);
}
}
