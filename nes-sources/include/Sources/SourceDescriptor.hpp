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

#include <cctype>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Any.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/ReflectionFwd.hpp>
#include <Util/Strings.hpp>
#include <Util/Variant.hpp>
#include <fmt/core.h>
#include <folly/hash/Hash.h>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{
class OperatorSerializationUtil;

enum class SourceBoundedness : uint8_t
{
    /// JOIN TABLE waits for end-of-stream and assumes a bounded source emits it in finite time.
    Bounded,
    Unknown,
};

class PluginSourceConfiguration
{
public:
    PluginSourceConfiguration(Identifier type, ExplicitAny pluginData) : type(std::move(std::move(type))), pluginData(std::move(pluginData))
    {
    }

    [[nodiscard]] const Identifier& getType() const { return type; }

    [[nodiscard]] const ExplicitAny& getPluginData() const { return pluginData; }

private:
    Identifier type;
    ExplicitAny pluginData;
};

class SourceDescriptor final
{
public:
    ~SourceDescriptor() = default;
    SourceDescriptor(const SourceDescriptor& other) = default;
    /// Deleted, because the descriptors have a const field
    SourceDescriptor& operator=(const SourceDescriptor& other) = delete;
    SourceDescriptor(SourceDescriptor&& other) noexcept = default;
    SourceDescriptor& operator=(SourceDescriptor&& other) noexcept = delete;

    friend std::weak_ordering operator<=>(const SourceDescriptor& lhs, const SourceDescriptor& rhs);

    /// The type-erased plugin config (std::any) is not comparable; two descriptors are considered
    /// equal if their identity and wiring match.
    friend bool operator==(const SourceDescriptor& lhs, const SourceDescriptor& rhs)
    {
        return lhs.physicalSourceId == rhs.physicalSourceId;
    }

    friend std::ostream& operator<<(std::ostream& out, const SourceDescriptor& descriptor);

    [[nodiscard]] const Identifier& getSourceType() const;
    [[nodiscard]] SourceBoundedness getBoundedness() const;
    [[nodiscard]] bool isRefreshable() const;
    [[nodiscard]] const Identifier& getInputFormatType() const;
    [[nodiscard]] InputFormatterDescriptor getInputFormatterDescriptor() const;

    [[nodiscard]] Host getHost() const;

    [[nodiscard]] const Schema<UnqualifiedUnboundField, Ordered>& getSchema() const;
    ///@returns either a number greater than zero, or a nullopt, indicating that the default value should be used
    [[nodiscard]] std::optional<size_t> getMaxInflightBuffers() const;
    [[nodiscard]] PhysicalSourceId getPhysicalSourceId() const;
    /// The source-defined config struct (e.g. GeneratorSourceConfig), type-erased. Produced by the
    /// source's SourceConfigRegistry entry, so the source factory can safely any_cast it back.
    [[nodiscard]] const ExplicitAny& getPluginData() const;

    [[nodiscard]] const std::optional<Identifier>& getLogicalSourceName() const;

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

private:
    friend class PhysicalSourceBuilder;
    friend OperatorSerializationUtil;
    friend struct Unreflector<SourceDescriptor>;
    friend struct Reflector<SourceDescriptor>;

    PhysicalSourceId physicalSourceId;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    Host host;
    std::optional<size_t> maxInflightBuffers;
    SourceBoundedness boundedness;
    bool refreshable;
    PluginSourceConfiguration pluginSourceConfig;
    InputFormatterDescriptor inputFormatterDescriptor;

    std::optional<Identifier> logicalSourceName;

    /// Used by the builder and by descriptor unreflection to create a valid SourceDescriptor.
    explicit SourceDescriptor(
        PhysicalSourceId physicalSourceId,
        Schema<UnqualifiedUnboundField, Ordered> schema,
        Host host,
        std::optional<size_t> maxInflightBuffers,
        SourceBoundedness boundedness,
        bool refreshable,
        PluginSourceConfiguration pluginData,
        InputFormatterDescriptor inputFormatterDescriptor,
        std::optional<Identifier> logicalSourceName);

public:
    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<std::optional<Schema<UnqualifiedUnboundField, Ordered>>> SCHEMA{
        Identifier::parse("SCHEMA"),
        "The schema of the source, only specifiable as an option in anonymous sources.",
        [](const ConfigLiteral& literal)
        { return tryGetOr<Schema<UnqualifiedUnboundField, Ordered>>(literal, expectedType<Schema<UnqualifiedUnboundField, Ordered>>()); },
        std::nullopt,
        "Not set"};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<std::optional<size_t>> MAX_INFLIGHT_BUFFERS{
        Identifier::parse("MAX_INFLIGHT_BUFFERS"),
        "The maximal number of inflight buffers, i.e. the buffers that have not been picked up by any operator yet. 0 or NULL indicates no "
        "per-source limit.",
        [](const ConfigLiteral& literal) -> std::expected<std::optional<size_t>, Exception>
        {
            if (std::holds_alternative<std::monostate>(literal))
            {
                return std::nullopt;
            }
            return tryGetOr<int64_t>(literal, expectedType<size_t>())
                .and_then(narrowConfigValue<int64_t, size_t>)
                .transform(
                    [](const size_t& value) -> std::optional<size_t>
                    {
                        if (value == 0)
                        {
                            return std::nullopt;
                        }
                        return value;
                    });
        },
        std::nullopt};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<Host> HOST{
        Identifier::parse("HOST"),
        "Where to place the source, in the form of host:port . Must be a NES node that is part of the topology.",
        [](const ConfigLiteral& literal) -> std::expected<Host, Exception>
        {
            return tryGetOr<std::string>(literal, expectedType<std::string>())
                .transform([](std::string&& value) { return Host{std::move(value)}; });
        }};
    /// Optional: attached workers pass the host out of band (e.g. as a catalog argument).

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<SourceBoundedness> BOUNDEDNESS{
        Identifier::parse("BOUNDEDNESS"),
        "UNKNOWN makes no termination guarantee; BOUNDED declares that the input reaches end-of-stream on its own.",
        [](const ConfigLiteral& literal)
        {
            return tryGetOr<std::string>(literal, expectedType<std::string>())
                .and_then(
                    [](const std::string& value) -> std::expected<SourceBoundedness, Exception>
                    {
                        const auto normalized = toUpperCase(value);
                        if (normalized == "UNKNOWN")
                        {
                            return SourceBoundedness::Unknown;
                        }
                        if (normalized == "BOUNDED")
                        {
                            return SourceBoundedness::Bounded;
                        }
                        return std::unexpected{InvalidConfigParameter("SOURCE.BOUNDEDNESS must be UNKNOWN or BOUNDED, got '{}'", value)};
                    });
        },
        SourceBoundedness::Unknown,
        "UNKNOWN"};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<bool> REFRESHABLE{
        Identifier::parse("REFRESHABLE"),
        "Check for a new table revision before each nonempty JOIN TABLE stream buffer. Requires a bounded File source.",
        false};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization) - process aborts anyway if config schema setup throws at startup
    static inline auto configSchema
        = createConfigSchema(Identifier::parse("SOURCE"), MAX_INFLIGHT_BUFFERS, HOST, SCHEMA, BOUNDEDNESS, REFRESHABLE);
};

template <>
struct Reflector<SourceDescriptor>
{
    Reflected operator()(const SourceDescriptor& sourceDescriptor, const ReflectionContext& context) const;
};

template <>
struct Unreflector<SourceDescriptor>
{
    SourceDescriptor operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

template <>
struct Reflector<PluginSourceConfiguration>
{
    Reflected operator()(const PluginSourceConfiguration& config, const ReflectionContext& context) const;
};

template <>
struct Unreflector<PluginSourceConfiguration>
{
    PluginSourceConfiguration operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

}

template <>
struct std::hash<NES::SourceDescriptor>
{
    size_t operator()(const NES::SourceDescriptor& sourceDescriptor) const noexcept
    {
        return folly::hash::hash_combine(sourceDescriptor.getSchema(), sourceDescriptor.getPhysicalSourceId());
    }
};

namespace NES::detail
{
struct ReflectedPluginSourceConfiguration
{
    Identifier type;
    Reflected pluginData;
};

struct ReflectedSourceDescriptor
{
    PhysicalSourceId physicalSourceId;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    Host host;
    std::optional<size_t> maxInflightBuffers;
    SourceBoundedness boundedness;
    bool refreshable;
    PluginSourceConfiguration pluginSourceConfig;
    InputFormatterDescriptor inputFormatterDescriptor;

    std::optional<Identifier> logicalSourceName;
};
}

FMT_OSTREAM(NES::SourceDescriptor);
