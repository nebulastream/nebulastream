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
#include <functional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>

#include <Configurations/Descriptor.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Sources/LogicalSource.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/ReflectionFwd.hpp>
#include <fmt/core.h>
#include <folly/hash/Hash.h>
#include <InputFormatterDescriptor.hpp>

namespace NES
{
class SourceCatalog;
class OperatorSerializationUtil;

class SourceDescriptor final : public Descriptor
{
public:
    ~SourceDescriptor() = default;
    SourceDescriptor(const SourceDescriptor& other) = default;
    /// Deleted, because the descriptors have a const field
    SourceDescriptor& operator=(const SourceDescriptor& other) = delete;
    SourceDescriptor(SourceDescriptor&& other) noexcept = default;
    SourceDescriptor& operator=(SourceDescriptor&& other) noexcept = delete;

    friend std::weak_ordering operator<=>(const SourceDescriptor& lhs, const SourceDescriptor& rhs);
    friend bool operator==(const SourceDescriptor& lhs, const SourceDescriptor& rhs) = default;


    friend std::ostream& operator<<(std::ostream& out, const SourceDescriptor& descriptor);

    [[nodiscard]] LogicalSource getLogicalSource() const;
    [[nodiscard]] std::string getSourceType() const;
    [[nodiscard]] std::string getInputFormatType() const;
    [[nodiscard]] InputFormatterDescriptor getInputFormatterDescriptor() const;

    [[nodiscard]] Host getHost() const;
    [[nodiscard]] PhysicalSourceId getPhysicalSourceId() const;

    [[nodiscard]] bool isAnonymousSource() const;

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

private:
    friend class SourceCatalog;
    friend OperatorSerializationUtil;
    friend struct Unreflector<SourceDescriptor>;
    friend struct Reflector<SourceDescriptor>;

    PhysicalSourceId physicalSourceId;
    LogicalSource logicalSource;
    std::string sourceType;
    Host host;
    InputFormatterDescriptor inputFormatterDescriptor;
    bool isAnonymous = false;


    /// Used by Sources to create a valid SourceDescriptor.
    explicit SourceDescriptor(
        PhysicalSourceId physicalSourceId,
        LogicalSource logicalSource,
        std::string_view sourceType,
        Host host,
        DescriptorConfig::Config config,
        const InputFormatterDescriptor& inputFormatterDescriptor,
        bool isAnonymous);

public:
    /// Per default, we set an 'invalid' number of max inflight buffers. We choose zero as an invalid number as giving zero buffers to a source would make it unusable.
    /// Given an invalid value, the NodeEngine takes its configured value. Otherwise, the source-specific configuration takes priority.
    static constexpr size_t INVALID_MAX_INFLIGHT_BUFFERS = 0;
    /// NOLINTNEXTLINE(cert-err58-cpp)
    static inline const DescriptorConfig::ConfigParameter<size_t> MAX_INFLIGHT_BUFFERS{
        "MAX_INFLIGHT_BUFFERS",
        INVALID_MAX_INFLIGHT_BUFFERS,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(MAX_INFLIGHT_BUFFERS, config); }};

    /// Marks that the real input/output formatting for this source's pipeline has been deliberately moved to
    /// another node (see QueryOptimizerNetworkConfiguration::deferInputFormatter/deferOutputFormatter). When set,
    /// the query compiler must not insert a Scan/Emit formatting step for this source's pipeline, even if the
    /// declared source/sink formats would otherwise not match, since the buffers are already in their final shape.
    /// NOLINTNEXTLINE(cert-err58-cpp)
    static inline const DescriptorConfig::ConfigParameter<bool> DEFER_FORMATTING{
        "DEFER_FORMATTING",
        false,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(DEFER_FORMATTING, config); }};

    /// NOLINTNEXTLINE(cert-err58-cpp)
    static inline std::unordered_map<std::string, DescriptorConfig::ConfigParameterContainer> parameterMap
        = DescriptorConfig::createConfigParameterContainerMap(MAX_INFLIGHT_BUFFERS, DEFER_FORMATTING);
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

}

template <>
struct std::hash<NES::SourceDescriptor>
{
    size_t operator()(const NES::SourceDescriptor& sourceDescriptor) const noexcept
    {
        return folly::hash::hash_combine(sourceDescriptor.getLogicalSource(), sourceDescriptor.getPhysicalSourceId());
    }
};

namespace NES::detail
{
struct ReflectedSourceDescriptor
{
    uint64_t physicalSourceId;
    LogicalSource logicalSource;
    std::string type;
    Host host;
    InputFormatterDescriptor inputFormatterDescriptor;
    bool isAnonymous;
    Reflected config;
};
}

FMT_OSTREAM(NES::SourceDescriptor);
