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
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Catalog.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>

namespace NES
{
namespace Bridge
{
struct PlanningTransaction;
}

/// Implements the optimizer's catalog by calling the Rust coordinator.
/// All calls run on the transaction of one request.
/// A call that fails in the coordinator throws `rust::Error`, with the error code at the start of its message.
class CatalogBridge final : public Catalog
{
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) the request's transaction outlives its catalog
    const Bridge::PlanningTransaction& cx;
    std::optional<Host> defaultHost;

public:
    /// The default host applies to the stored query sources, as it applies to the statement that is being planned.
    CatalogBridge(const Bridge::PlanningTransaction& cx, std::optional<Host> defaultHost) : cx{cx}, defaultHost{std::move(defaultHost)} { }

    [[nodiscard]] std::unordered_set<SourceDescriptor> resolveSource(const Identifier& name) const override;
    [[nodiscard]] std::vector<LogicalOperator> getQuerySources(const Identifier& name) const override;
    SourceDescriptor createAnonymousSource(
        ConnectorKind kind,
        Schema<UnqualifiedUnboundField, Ordered> schema,
        GeneralSourceConfig generalConfig,
        PluginSourceConfiguration pluginConfig,
        InputFormatterDescriptor formatter) override;

    [[nodiscard]] SinkDescriptor getSinkDescriptor(const Identifier& name) const override;
    SinkDescriptor createAnonymousSink(
        ConnectorKind kind,
        AnonymousSinkSchema schema,
        GeneralSinkConfig generalConfig,
        PluginSinkConfiguration pluginConfig,
        OutputFormatterDescriptor formatter) override;

    [[nodiscard]] PlacementTopology getPlacementTopology() const override;

    [[nodiscard]] RegisteredModel getModel(std::string_view name) const override;

    [[nodiscard]] bool containsQuery(const Identifier& name) const override;
};

}
