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

namespace NES
{

/// How QueryEngine::stop ends a query.
enum class StopRequestType : uint8_t
{
    /// The engine stops sources and runs each initialized pipeline's stop hook.
    /// Queued work in the first pipeline after a source can expire.
    /// A sink that keeps retrying a write or flush can block the stop indefinitely.
    Graceful,
    /// The pipelines drop their pending tasks and skip their stops, also during a graceful stop.
    /// The stop ends even if a sink cannot accept more data, but the data that the query still holds is lost.
    HardStop,
};

}
