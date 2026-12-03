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

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <variant>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/SourceDescriptor.hpp>

#include <Sinks/SinkDescriptor.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>
#include <NetworkTopology.hpp>

namespace NES
{
struct GeneralSourceConfig;
struct GeneralSinkConfig;

/// Anonymous connectors are written inline in a query.
/// Internal ones are created by the optimizer, for example the network channel between two workers.
enum class ConnectorKind : uint8_t
{
    Anonymous,
    Internal,
};

namespace CapacityKind
{
struct Unlimited
{
};

struct Limited
{
    size_t value;
};
}

using Capacity = std::variant<CapacityKind::Unlimited, CapacityKind::Limited>;

/// A physical source and the input formatter that parses its bytes.
/// The catalog stores the formatter with the physical source, but the optimizer places it as an operator of its own.
struct ResolvedSource
{
    SourceDescriptor descriptor;
    InputFormatterDescriptor inputFormatter;
};

struct WorkerInfo
{
    std::string dataAddress;
    Capacity freeCapacity;
};

struct PlacementTopology
{
    NetworkTopology graph;
    std::unordered_map<Host, WorkerInfo> workers;
};

/// The optimizer's access to the catalog while it binds and places one query.
/// The bridge implements it on the open transaction of the coordinator.
/// A lookup of an unknown name throws.
/// Anonymous and internal connectors receive their IDs when they are registered.
class Catalog
{
public:
    virtual ~Catalog() = default;

    /// Source catalog
    [[nodiscard]] virtual std::vector<ResolvedSource> resolveSource(const Identifier& name) const = 0;
    /// The catalog stores the formatter with the source, but the returned descriptor does not hold it:
    /// the caller places the formatter as an operator of its own.
    virtual SourceDescriptor createAnonymousSource(
        ConnectorKind kind,
        Schema<UnqualifiedUnboundField, Ordered> schema,
        GeneralSourceConfig generalConfig,
        PluginSourceConfiguration pluginConfig,
        InputFormatterDescriptor formatter) = 0;

    /// Sink catalog
    [[nodiscard]] virtual SinkDescriptor getSinkDescriptor(const Identifier& name) const = 0;
    virtual SinkDescriptor createAnonymousSink(
        ConnectorKind kind,
        AnonymousSinkSchema schema,
        GeneralSinkConfig generalConfig,
        PluginSinkConfiguration pluginConfig,
        OutputFormatterDescriptor formatter) = 0;

    /// Worker catalog
    [[nodiscard]] virtual PlacementTopology getPlacementTopology() const = 0;

    /// Model catalog
    [[nodiscard]] virtual RegisteredModel getModel(std::string_view name) const = 0;

    /// Query catalog
    /// True when a query holds the name.
    /// A dropped query releases its name.
    [[nodiscard]] virtual bool containsQuery(const Identifier& name) const = 0;
};
}
