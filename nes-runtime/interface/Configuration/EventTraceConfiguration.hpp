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

#include <string>
#include <utility>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{

/// Settings of the event trace (Util/EventTrace.hpp), nested under WorkerConfiguration as `worker.event_trace.*`. They have an
/// effect only in builds with an event trace backend.
struct EventTraceConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    EventTraceConfiguration() = delete;

    EventTraceConfiguration(bool enabled, std::string query, std::string prefix)
        : enabled(enabled), query(std::move(query)), prefix(std::move(prefix))
    {
    }

    /// Whether the worker records events from its start. Recording can also be turned on and off while the worker runs.
    bool enabled;
    /// Per-buffer events are recorded only for queries whose printed QueryId contains this text; empty selects every query.
    std::string query;
    /// The ring backend writes `<prefix>.<pid>.bin` and `<prefix>.<pid>.plan` when recording first turns on.
    std::string prefix;

    static EventTraceConfiguration fromConfig(const InstantiatedConfig& config);
};
}
