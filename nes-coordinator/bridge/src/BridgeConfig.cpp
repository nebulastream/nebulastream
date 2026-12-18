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
#include <ranges>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Util/Reflection.hpp>
#include <Util/Strings.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <rfl/json/read.hpp>
#include <rfl/json/write.hpp>
#include <rust/cxx.h>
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
        const std::string rendered{buffer.data(), end};
        return rendered.contains('.') ? rendered : rendered + ".0";
    }
    return fmt::format("{}", literal);
}

std::unordered_map<std::string, std::string> readOptions(const rust::Str optionsJson)
{
    auto options = rfl::json::read<std::unordered_map<std::string, std::string>>(std::string{optionsJson});
    if (!options)
    {
        throw CannotDeserialize("Failed to deserialize options from JSON: {}", options.error().what());
    }
    return std::move(*options);
}

std::vector<LiteralConfigValue> setupOptions(const rust::Str optionsJson)
{
    const auto options = readOptions(optionsJson);
    std::vector<LiteralConfigValue> literals;
    literals.reserve(options.size());
    for (const auto& [name, value] : options)
    {
        auto identifier = Identifier::tryParse(name);
        if (!identifier.has_value())
        {
            throw InvalidConfigParameter("Invalid connector option '{}': {}", name, identifier.error().what());
        }
        /// A value without a literal form stays a string, for example a delimiter of only whitespace.
        auto parsed = parseConfigLiteral(value);
        literals.emplace_back(std::move(*identifier), parsed ? std::move(*parsed) : ConfigLiteral{value});
    }
    return literals;
}

std::pair<Schema<LiteralConfigValue, Ordered>, Identifier>
setupConnectorOptions(rust::Str worker, rust::Str pluginConfig, rust::Str parserConfig, const QualifiedIdentifier& workerField)
{
    auto formatterOptions = createConfigLiteralSchema(setupOptions(parserConfig));
    auto formatterType = formatterOptions.getFieldByName(QualifiedIdentifier::parse("TYPE"));
    if (!formatterType.has_value())
    {
        throw InvalidConfigParameter("The parser config must specify TYPE");
    }
    auto type = unwrapOrThrow(tryGetOr<std::string>(formatterType->getValue(), expectedType<std::string>()).and_then(Identifier::tryParse));
    auto options = setupOptions(pluginConfig);
    std::ranges::copy(formatterOptions, std::back_inserter(options));
    options.emplace_back(workerField, std::string{worker});
    return {createConfigLiteralSchema(std::move(options)), std::move(type)};
}

}

Schema<LiteralConfigValue, Ordered> parseOptions(const rust::Str optionsJson)
{
    const auto options = readOptions(optionsJson);
    std::vector<LiteralConfigValue> literals;
    literals.reserve(options.size());
    for (const auto& [name, value] : options)
    {
        literals.push_back(parseConfigEntry(name, value));
    }
    return createConfigLiteralSchema(std::move(literals));
}

std::unique_ptr<PlannerBridge> make_planner(const rust::Str optionsJson, const WorkerMode mode)
{
    auto config = resolveConfiguration<QueryOptimizerConfiguration>(parseOptions(optionsJson));
    if (!config)
    {
        throw InvalidConfigParameter("{}", config.error());
    }
    return std::make_unique<PlannerBridge>(std::move(*config), mode);
}

SplitOptions split_options(const rust::Vec<rust::String>& arguments)
{
    std::vector<std::string> parsedArguments;
    parsedArguments.reserve(arguments.size());
    for (const auto& argument : arguments)
    {
        parsedArguments.push_back(static_cast<std::string>(argument));
    }
    const auto [optimizer, worker] = splitOptimizerConfig(parseCommandLineConfig(parsedArguments));
    const auto toJson = [](const Schema<LiteralConfigValue, Ordered>& literals)
    {
        std::unordered_map<std::string, std::string> options;
        for (const auto& literal : literals)
        {
            const auto name = literal.getFullyQualifiedName()
                | std::views::transform(
                                  [](const Identifier& part)
                                  { return part.isCaseSensitive() ? std::string{part.getOriginalString()} : part.asCanonicalString(); });
            options.emplace(fmt::format("{}", fmt::join(name, ".")), renderLiteral(literal.getValue()));
        }
        return rfl::json::write(options);
    };
    return {.optimizer = toJson(optimizer), .worker = toJson(worker)};
}

ResolvedSourceConfig resolve_setup_source(rust::Str sourceType, rust::Str worker, rust::Str sourceConfig, rust::Str parserConfig)
{
    const auto [options, formatterType]
        = setupConnectorOptions(worker, sourceConfig, parserConfig, QualifiedIdentifier::parse("SOURCE.WORKER"));
    const auto schema
        = unwrapOrThrow(SourceConfigSchema::create(unwrapOrThrow(Identifier::tryParse(std::string{sourceType})), formatterType));
    auto [general, plugin, formatter, declaredSchema] = unwrapOrThrow(schema.resolveConfigs(options));
    if (declaredSchema.has_value())
    {
        throw InvalidConfigParameter("A physical source attached to a logical source cannot specify its own schema");
    }
    const CatalogConfig::ResolvedSourceOptions resolved{
        .maxInflightBuffers = general.maxInflightBuffers, .pluginSourceConfig = std::move(plugin)};
    return {
        .source_config = rfl::json::write(*ReflectionContext{}.reflect(resolved)),
        .parser_config = rfl::json::write(*ReflectionContext{}.reflect(formatter))};
}

rust::String resolve_setup_sink(rust::Str sinkType, rust::Str worker, rust::Str sinkConfig, rust::Str parserConfig)
{
    const auto [options, formatterType]
        = setupConnectorOptions(worker, sinkConfig, parserConfig, QualifiedIdentifier::parse("SINK.WORKER"));
    const auto schema = unwrapOrThrow(SinkConfigSchema::create(unwrapOrThrow(Identifier::tryParse(std::string{sinkType})), formatterType));
    auto [general, declaredSchema, plugin, formatter] = unwrapOrThrow(schema.resolveConfigs(options));
    if (!std::holds_alternative<std::monostate>(declaredSchema))
    {
        throw InvalidConfigParameter("A named sink declares its schema separately from its options");
    }
    const auto resolved = CatalogConfig::ResolvedSinkOptions::create(general, std::move(plugin), std::move(formatter));
    return rfl::json::write(*ReflectionContext{}.reflect(resolved));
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

std::string literalToSql(const LiteralConfigValue& literal)
{
    const auto path = literal.getFullyQualifiedName()
        | std::views::transform([](const Identifier& part) { return fmt::format(R"("{}")", part.getOriginalString()); });
    return fmt::format("'{}' AS {}", replaceAll(renderLiteral(literal.getValue()), "'", "''"), fmt::join(path, "."));
}

}
