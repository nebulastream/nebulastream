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
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Types/NESType.hpp>
#include <Util/RuntimeRegistry.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

using SinkConfigSchemaProviderFn = std::function<Schema<QualifiedErasedConfigField, Ordered>()>;

struct SinkTypeTrait
{
    Identifier sinkType;
};

/// Value representation produced by SQL anonymous sink constructors (e.g. `FileSink(...)`, `VoidSink()`, `ChecksumSink()`).
/// Carries the sink type and config literal schema without depending on `LogicalOperator`,
/// avoiding circular dependencies between `nes-sinks` and `nes-logical-operators`.
struct BoundAnonymousSink
{
    Identifier sinkType;
    Schema<LiteralConfigValue, Ordered> configOptions;

    [[nodiscard]] std::expected<
        std::tuple<GeneralSinkConfig, AnonymousSinkSchema, PluginSinkConfiguration, OutputFormatterDescriptor>,
        Exception>
    resolve(
        const Schema<ConfigFieldDefault, Ordered>& configDefaults = {},
        const Schema<ConfigFieldTransformation, Unordered>& configTransformations = {}) const;
};

class SinkConfigSchemaRegistry
    : public RuntimeRegistry<SinkConfigSchemaRegistry, std::string, SinkConfigSchemaProviderFn, /*CaseSensitive*/ false>
{
public:
    static constexpr bool EXPOSE_TO_SQL_SCOPE = true;

    static SinkConfigSchemaRegistry& instance();
    static NESTypeClass sinkTypeClass();
    static std::vector<NamedNESParametrizedTypeClass> getParametrizedTypeClasses();

    [[nodiscard]] std::optional<Schema<QualifiedErasedConfigField, Ordered>> getSchema(const std::string& sinkType) const
    {
        if (const auto provider = find(sinkType))
        {
            return (*provider)();
        }
        return std::nullopt;
    }
};

NESTypeConstructor makeSinkConfigSchemaTypeConstructor(std::string_view sinkTypeName, SinkConfigSchemaProviderFn provider);

}
