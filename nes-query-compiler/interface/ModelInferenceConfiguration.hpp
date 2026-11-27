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
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/ModelInferenceMode.hpp>

namespace NES
{

struct ModelInferenceConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    ModelInferenceConfiguration() = delete;

    ModelInferenceConfiguration(ModelInferenceMode mode, uint64_t numStreams, uint64_t copyMaxSizeInBytes)
        : mode(mode), numStreams(numStreams), copyMaxSizeInBytes(copyMaxSizeInBytes)
    {
    }

    ModelInferenceMode mode;
    /// OpenVINO's num_streams in SHARED mode, 0 = one per worker thread.
    uint64_t numStreams;
    /// THROUGHPUT copies models up to this size.
    uint64_t copyMaxSizeInBytes;

    static ModelInferenceConfiguration fromConfig(const InstantiatedConfig& config);
};
}
