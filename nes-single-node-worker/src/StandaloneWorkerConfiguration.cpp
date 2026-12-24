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

#include <StandaloneWorkerConfiguration.hpp>

#include <algorithm>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <boost/url/ipv4_address.hpp>
#include <boost/url/ipv6_address.hpp>
#include <fmt/format.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Validation/EndpointValidation.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/WorkerName.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Strings.hpp>
#include <Util/Variant.hpp>
#include <ErrorHandling.hpp>
#include <SingleNodeWorkerConfiguration.hpp>

namespace NES
{
namespace
{
std::expected<std::optional<std::string>, Exception> registrationString(const ConfigLiteral& literal)
{
    return tryGetOr<std::string>(literal, expectedType<std::string>());
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::optional<std::string>> HOSTNAME{
    Identifier::parse("hostname"),
    "Register this worker using its reachable hostname. The data address defaults to this host on port 9090.",
    registrationString,
    std::nullopt,
    "registration disabled"};
const ConfigField<std::optional<std::string>> NAME{
    Identifier::parse("name"), "Case-sensitive catalog key. Requires hostname.", registrationString, std::nullopt, "full hostname"};
const ConfigField<std::optional<std::string>> COORDINATOR{
    Identifier::parse("coordinator"),
    "Coordinator gRPC host:port. Requires hostname.",
    registrationString,
    std::nullopt,
    RegistrationOptions::DefaultCoordinator};
const ConfigField<std::optional<int32_t>> MAX_OPERATORS{
    Identifier::parse("max_operators"),
    "Maximum number of operators for placement. Requires hostname.",
    [](const ConfigLiteral& literal) -> std::expected<std::optional<int32_t>, Exception>
    {
        return tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(narrowConfigValue<int64_t, int32_t, std::numeric_limits<int32_t>::max(), 0>);
    },
    std::nullopt,
    "unlimited"};

/// NOLINTEND(bugprone-throwing-static-initialization)

/// Match the catalog's NetworkAddr without resolving DNS.
/// A trailing dot can affect lookup, for example `Worker-1.local.` becomes `worker-1.local.`.
NetworkHost normalizeHost(const std::string_view host, const std::string_view option)
{
    if (host.starts_with('[') and host.ends_with(']'))
    {
        if (const auto address = boost::urls::parse_ipv6_address(host.substr(1, host.size() - 2));
            address and not address->is_unspecified() and *address != boost::urls::ipv6_address{boost::urls::ipv4_address{}})
        {
            return NetworkHost{fmt::format("[{}]", address->to_string())};
        }
    }
    else if (const auto address = boost::urls::parse_ipv4_address(host); address)
    {
        if (not address->is_unspecified())
        {
            return NetworkHost{address->to_string()};
        }
    }
    else
    {
        const auto dns = host.ends_with('.') ? host.substr(0, host.size() - 1) : host;
        const bool looksLikeIPv4 = std::ranges::count(dns, '.') == 3 and dns.find_first_not_of("0123456789.") == std::string_view::npos;
        if (not looksLikeIPv4 and EndpointValidation::isValidHostname(dns))
        {
            return NetworkHost{toLowerCase(host)};
        }
    }
    throw InvalidConfigParameter("Invalid host '{}' for {}. Supply a reachable hostname or IP address.", host, option);
}

std::string parseEndpoint(const std::string_view endpoint, const std::string_view option)
{
    if (const auto separator = endpoint.rfind(':'); separator != std::string_view::npos)
    {
        const auto portText = endpoint.substr(separator + 1);
        if (const auto port = from_chars<uint16_t>(portText);
            port and *port != 0 and portText.find_first_not_of("0123456789") == std::string_view::npos)
        {
            return formatEndpoint(normalizeHost(endpoint.substr(0, separator), option), *port);
        }
    }
    throw InvalidConfigParameter("Invalid {} '{}'. Expected host:port with a port from 1 to 65535.", option, endpoint);
}
}

std::string formatEndpoint(const NetworkHost& host, const uint16_t port)
{
    return fmt::format("{}:{}", host.view(), port);
}

Schema<QualifiedErasedConfigField, Ordered> StandaloneWorkerConfiguration::getConfigSchema()
{
    return createConfigSchema(SingleNodeWorkerConfiguration::getConfigSchema(), HOSTNAME, NAME, COORDINATOR, MAX_OPERATORS);
}

StandaloneWorkerConfiguration StandaloneWorkerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    auto worker = SingleNodeWorkerConfiguration::fromConfig(config);
    const auto hostname = config.get(HOSTNAME);
    const auto name = config.get(NAME);
    const auto coordinator = config.get(COORDINATOR);
    const auto maxOperators = config.get(MAX_OPERATORS);
    if (not hostname)
    {
        if (name or coordinator or maxOperators)
        {
            throw InvalidConfigParameter("Worker registration requires hostname when name, coordinator or max_operators is set.");
        }
        return {.worker = std::move(worker), .registration = std::nullopt};
    }

    auto advertisedHost = normalizeHost(*hostname, "hostname");
    auto workerName = unwrapOrThrow(tryParseWorkerName(name ? *name : *hostname));
    constexpr uint16_t defaultDataPort = 9090;
    worker.dataAddress
        = worker.dataAddress.empty() ? formatEndpoint(advertisedHost, defaultDataPort) : parseEndpoint(worker.dataAddress, "data_address");
    return {
        .worker = std::move(worker),
        .registration = RegistrationOptions{
            .workerName = std::move(workerName),
            .advertisedHost = std::move(advertisedHost),
            .coordinator = coordinator.transform([](const auto& value) { return parseEndpoint(value, "coordinator"); }),
            .maxOperators = maxOperators}};
}
}
