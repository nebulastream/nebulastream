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
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{

struct TopologyWorker
{
    Identifier name;
    /// Only remote workers need a control address.
    std::optional<std::string> host;
    /// Other workers send data to this address.
    std::string dataAddress;
    /// The worker accepts at most this many operators, and any number if not set.
    std::optional<uint64_t> maxOperators;
    /// This worker can send data to these workers.
    std::vector<Identifier> downstream;
    /// Settings of an embedded worker, with lower precedence than the command line and the test file.
    Schema<LiteralConfigValue, Ordered> config;
};

/// The content of a topology file.
struct ClusterConfiguration
{
    std::vector<TopologyWorker> workers;
    std::vector<Identifier> allowSourcePlacement;
    std::vector<Identifier> allowSinkPlacement;
};

}
