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

#include <cstdint>
#include <optional>
#include <string>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <SingleNodeWorkerConfiguration.hpp>

namespace NES
{
using NetworkHost = NESStrongStringType<struct NetworkHost_, "INVALID">;

[[nodiscard]] std::string formatEndpoint(const NetworkHost& host, uint16_t port);

struct RegistrationOptions
{
    static constexpr auto DefaultCoordinator = "127.0.0.1:7374";

    Host workerName;
    NetworkHost advertisedHost;
    std::optional<std::string> coordinator;
    std::optional<int32_t> maxOperators;
};

struct StandaloneWorkerConfiguration
{
    SingleNodeWorkerConfiguration worker;
    std::optional<RegistrationOptions> registration;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();
    static StandaloneWorkerConfiguration fromConfig(const InstantiatedConfig& config);
};
}
