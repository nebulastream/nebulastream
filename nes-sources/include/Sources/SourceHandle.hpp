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

#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <ostream>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceReturnType.hpp>
#include <Util/Logger/Formatter.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <BackpressureManager.hpp>

namespace NES
{

/// Hides SourceThread implementation.
class SourceThread;
class SourceHandle;

/// Each instance of a SourceHandle gets its own non-dereferenceable ID, derived from its stable heap address.
class SourceInstanceId
{
    std::uintptr_t sourceInstanceAddress;

public:
    explicit SourceInstanceId(const SourceHandle& sourceHandle)
        : sourceInstanceAddress(std::bit_cast<std::uintptr_t>(std::addressof(sourceHandle)))
    {
    }

    friend std::ostream& operator<<(std::ostream& os, const SourceInstanceId& sourceInstanceId);

    friend bool operator==(const SourceInstanceId& lhs, const SourceInstanceId& rhs);

    friend struct std::hash<SourceInstanceId>;
};

struct SourceRuntimeConfiguration
{
    size_t inflightBufferLimit;
};

/// Interface class to handle sources.
/// Created from a source descriptor via the SourceProvider.
/// start(): The underlying source starts consuming data. All queries using the source start processing.
/// stop(): The underlying source stops consuming data, notifying the QueryEngine,
/// that decides whether to keep queries, which used the particular source, alive.
class SourceHandle
{
public:
    explicit SourceHandle(
        BackpressureListener backpressureListener,
        const std::vector<OriginId>& originIds,
        SourceRuntimeConfiguration configuration,
        std::shared_ptr<AbstractBufferProvider> bufferPool,
        std::unique_ptr<Source> sourceImplementation);

    SourceHandle(const SourceHandle&) = delete;
    SourceHandle& operator=(const SourceHandle&) = delete;
    SourceHandle(SourceHandle&&) = delete;
    SourceHandle& operator=(SourceHandle&&) = delete;

    ~SourceHandle();

    bool start(SourceReturnType::EmitFunction&& emitFunction) const;
    void stop() const;

    /// Tries to stop the source within a given timeout.
    [[nodiscard]] NES::SourceReturnType::TryStopResult tryStop(std::chrono::milliseconds timeout) const;

    friend std::ostream& operator<<(std::ostream& out, const SourceHandle& sourceHandle);

    [[nodiscard]] SourceInstanceId getSourceInstanceId() const { return SourceInstanceId{*this}; }

    [[nodiscard]] const std::vector<OriginId>& getOriginIds() const;

    const SourceRuntimeConfiguration& getRuntimeConfiguration() const { return configuration; }

private:
    SourceRuntimeConfiguration configuration;
    /// Used to print the data source via the overloaded '<<' operator.
    std::unique_ptr<SourceThread> sourceThread;
};

}

template <>
struct std::hash<NES::SourceInstanceId>
{
    size_t operator()(const NES::SourceInstanceId& obj) const noexcept;
};

FMT_OSTREAM(NES::SourceInstanceId);
FMT_OSTREAM(NES::SourceHandle);
