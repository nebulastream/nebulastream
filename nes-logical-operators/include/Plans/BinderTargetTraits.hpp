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

#include <expected>
#include <functional>

#include <Configurations/ConfigField.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Types/NESType.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Context passed by `StatementBinder` to open binder target traits (sources, sinks, relational operators).
struct BinderResolutionContext
{
    const Schema<ConfigFieldDefault, Ordered>& defaultConfigValues;
    const Schema<ConfigFieldTransformation, Unordered>& configTransformations;
};

/// Open `TypeTrait` for any `NESType` whose `NESValue` can appear as a relational input in a SQL `FROM` clause.
/// Built-in external trait rules implement this for `LogicalOperatorTypeTrait` and `SourceTypeTrait`, and
/// plugins can attach it to arbitrary custom types without modifying `StatementBinder`.
struct RelationalStreamTypeTrait
{
    std::function<std::expected<LogicalPlan, Exception>(const NESValue&, const BinderResolutionContext&)> toLogicalPlan;
};

/// Open `TypeTrait` for any `NESType` whose `NESValue` can appear as a sink target in a SQL `INTO` clause.
/// Built-in external trait rules implement this for `SinkTypeTrait`, and plugins can attach it to custom
/// sink target types without modifying `StatementBinder`.
struct SinkTargetTypeTrait
{
    std::function<std::expected<LogicalPlan, Exception>(const NESValue&, LogicalPlan, const BinderResolutionContext&)> attachToPlan;
};

/// Open `TypeTrait` indicating that a callable `NESType` expects SQL expression arguments (bound with
/// `QueryBindState`, e.g. `LogicalFunction` / `AggregationLogicalFunction` / `LogicalOperator`) rather than
/// pure constant literal `NESValue`s.
struct SqlExpressionArgumentsTypeTrait
{
    /// When true, bare identifier arguments that resolved to non-expression scope values fall back to
    /// `UnboundFieldAccessLogicalFunction` when inside a query scope.
    bool treatBareIdentifiersAsFieldAccess = true;
};

}
