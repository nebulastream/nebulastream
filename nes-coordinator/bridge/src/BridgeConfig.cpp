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

#include <BridgeConfig.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Util/Reflection.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <rfl/json/read.hpp>
#include <rfl/json/write.hpp>
#include <rust/cxx.h>
#include <yaml-cpp/yaml.h>
#include <CatalogConfig.hpp>
#include <ErrorHandling.hpp>
#include <PlannerBridge.hpp>
#include <QueryOptimizerConfiguration.hpp>

namespace NES::Bridge
{
namespace
{

/// A double is written in fixed notation and always with a decimal point, so that it is read back as a double.
std::string renderLiteral(const ConfigLiteral& literal)
{
    if (const auto* value = std::get_if<double>(&literal))
    {
        std::array<char, 512> buffer{};
        const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), *value, std::chars_format::fixed);
        INVARIANT(error == std::errc{}, "a double fits the buffer in fixed notation");
        std::string rendered{buffer.data(), end};
        return rendered.contains('.') ? rendered : rendered + ".0";
    }
    return fmt::format("{}", literal);
}

std::vector<LiteralConfigValue> setupOptions(rust::Str config)
{
    const auto options = YAML::Load(std::string{config});
    if (options.IsNull())
    {
        return {};
    }
    if (!options.IsMap())
    {
        throw InvalidConfigParameter("Expected an object of connector options");
    }
    std::vector<LiteralConfigValue> literals;
    literals.reserve(options.size());
    for (const auto& entry : options)
    {
        auto name = entry.first.as<std::string>();
        if (name.size() > 2 && name.front() == '`' && name.back() == '`')
        {
            name.front() = name.back() = '"';
        }
        if (!entry.second.IsScalar())
        {
            throw InvalidConfigParameter("Expected a scalar for connector option '{}'", name);
        }
        auto value = entry.second.as<std::string>();
        auto parsed = parseConfigLiteral(value);
        literals.emplace_back(
            QualifiedIdentifier::create(unwrapOrThrow(Identifier::tryParse(std::move(name)))),
            parsed ? std::move(*parsed) : ConfigLiteral{std::move(value)});
    }
    return literals;
}

std::pair<Schema<LiteralConfigValue, Ordered>, Identifier>
setupConnectorOptions(rust::Str host, rust::Str pluginConfig, rust::Str parserConfig, const QualifiedIdentifier& hostField)
{
    auto formatterOptions = createConfigLiteralSchema(setupOptions(parserConfig));
    auto formatterType = formatterOptions.getFieldByName(QualifiedIdentifier::parse("TYPE"));
    if (!formatterType.has_value())
    {
        throw InvalidConfigParameter("The parser config must specify TYPE");
    }
    auto type = unwrapOrThrow(tryGetOr<std::string>(formatterType->getValue(), expectedType<std::string>()).and_then(Identifier::tryParse));
    auto options = setupOptions(pluginConfig);
    for (const auto& formatterOption : formatterOptions)
    {
        options.push_back(formatterOption);
    }
    options.emplace_back(hostField, std::string{host});
    return {createConfigLiteralSchema(std::move(options)), std::move(type)};
}

}

std::optional<Host> defaultHostFor(WorkerMode mode)
{
    return mode == WorkerMode::Embedded ? std::optional{Host{std::string{embeddedDefaultHost}}} : std::nullopt;
}

std::unique_ptr<PlannerBridge> make_planner_from_setup(const rust::Str setupYaml, WorkerMode mode)
{
    std::vector<LiteralConfigValue> literals;
    if (!setupYaml.empty())
    {
        const auto setup = YAML::Load(std::string{setupYaml});
        if (const auto optimizer = setup["optimizer"]; optimizer.IsDefined())
        {
            const QualifiedIdentifier prefix{std::vector{Identifier::parse("optimizer")}};
            for (const auto& literal : flattenYAMLConfig(optimizer))
            {
                literals.emplace_back(prefix + literal.getFullyQualifiedName(), literal.getValue());
            }
        }
    }
    auto config = resolveConfiguration<QueryOptimizerConfiguration>(createConfigLiteralSchema(std::move(literals)));
    if (!config)
    {
        throw InvalidConfigParameter("{}", config.error());
    }
    return std::make_unique<PlannerBridge>(std::move(*config), defaultHostFor(mode));
}

ResolvedSourceConfig resolve_setup_source(rust::Str sourceType, rust::Str host, rust::Str sourceConfig, rust::Str parserConfig)
{
    const auto [options, formatterType]
        = setupConnectorOptions(host, sourceConfig, parserConfig, QualifiedIdentifier::parse("SOURCE.HOST"));
    const auto schema
        = unwrapOrThrow(SourceConfigSchema::create(unwrapOrThrow(Identifier::tryParse(std::string{sourceType})), formatterType));
    auto [general, plugin, formatter, declaredSchema] = unwrapOrThrow(schema.resolveConfigs(options));
    if (declaredSchema.has_value())
    {
        throw InvalidConfigParameter("A physical source attached to a logical source cannot specify its own schema");
    }
    const CatalogConfig::ResolvedSourceOptions resolved{
        .maxInflightBuffers = general.maxInflightBuffers, .pluginConfig = std::move(plugin)};
    return {
        .source_config = rust::String{rfl::json::write(*ReflectionContext{}.reflect(resolved))},
        .parser_config = rust::String{rfl::json::write(*ReflectionContext{}.reflect(formatter))}};
}

rust::String resolve_setup_sink(rust::Str sinkType, rust::Str host, rust::Str sinkConfig, rust::Str parserConfig)
{
    const auto [options, formatterType] = setupConnectorOptions(host, sinkConfig, parserConfig, QualifiedIdentifier::parse("SINK.HOST"));
    const auto schema = unwrapOrThrow(SinkConfigSchema::create(unwrapOrThrow(Identifier::tryParse(std::string{sinkType})), formatterType));
    auto [general, declaredSchema, plugin, formatter] = unwrapOrThrow(schema.resolveConfigs(options));
    if (!std::holds_alternative<std::monostate>(declaredSchema))
    {
        throw InvalidConfigParameter("A named sink declares its schema separately from its options");
    }
    const CatalogConfig::ResolvedSinkOptions resolved{
        .addTimestamp = general.addTimestamp,
        .backpressureUpperThreshold = general.backpressureUpperThreshold,
        .backpressureLowerThreshold = general.backpressureLowerThreshold,
        .pluginConfig = std::move(plugin),
        .outputFormatter = std::move(formatter)};
    return rust::String{rfl::json::write(*ReflectionContext{}.reflect(resolved))};
}

SplitConfig splitOptimizerConfig(const Schema<LiteralConfigValue, Ordered>& literals)
{
    std::vector<LiteralConfigValue> optimizer;
    std::vector<LiteralConfigValue> worker;
    std::ranges::partition_copy(
        literals,
        std::back_inserter(optimizer),
        std::back_inserter(worker),
        [](const LiteralConfigValue& literal) { return *literal.getFullyQualifiedName().begin() == Identifier::parse("optimizer"); });
    return {.optimizer = createConfigLiteralSchema(std::move(optimizer)), .worker = createConfigLiteralSchema(std::move(worker))};
}

Schema<LiteralConfigValue, Ordered> literalsFromJson(const std::string& json)
{
    if (json.empty())
    {
        return {};
    }
    auto parsed = rfl::json::read<std::unordered_map<std::string, std::string>>(json);
    if (!parsed)
    {
        throw CannotDeserialize("Failed to deserialize config from JSON: {}", parsed.error().what());
    }
    std::vector<LiteralConfigValue> literals;
    literals.reserve(parsed->size());
    for (const auto& [key, value] : *parsed)
    {
        literals.push_back(parseConfigEntry(key, value));
    }
    return createConfigLiteralSchema(std::move(literals));
}

std::string literalToSql(const LiteralConfigValue& literal)
{
    const auto path = literal.getFullyQualifiedName()
        | std::views::transform([](const Identifier& part) { return fmt::format(R"("{}")", part.getOriginalString()); });
    return fmt::format("'{}' AS {}", replaceAll(renderLiteral(literal.getValue()), "'", "''"), fmt::join(path, "."));
}

}
