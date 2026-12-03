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

#include <chrono>
#include <cstddef>
#include <memory>
#include <Codecs/Decoder.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceReturnType.hpp>
#include <Util/Logger/Formatter.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <BackpressureChannel.hpp>

namespace NES
{

/// Hides SourceThread implementation.
class SourceThread;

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
        OriginId originId, /// Todo #241: Rethink use of originId for sources, use new identifier for unique identification.
        SourceRuntimeConfiguration configuration,
        std::shared_ptr<AbstractBufferProvider> bufferPool,
        std::unique_ptr<Source> sourceImplementation);

    /// The source thread runs the decoder on the bytes that the source reads, before it emits them.
    explicit SourceHandle(
        BackpressureListener backpressureListener,
        OriginId originId,
        SourceRuntimeConfiguration configuration,
        std::shared_ptr<AbstractBufferProvider> bufferPool,
        std::unique_ptr<Source> sourceImplementation,
        std::unique_ptr<Decoder> decoder);

    ~SourceHandle();

    bool start(SourceReturnType::EmitFunction&& emitFunction) const;
    void stop() const;

    /// Tries to stop the source within a given timeout.
    [[nodiscard]] NES::SourceReturnType::TryStopResult tryStop(std::chrono::milliseconds timeout) const;

    friend std::ostream& operator<<(std::ostream& out, const SourceHandle& sourceHandle);

    /// Todo #241: Rethink use of originId for sources, use new identifier for unique identification.
    [[nodiscard]] OriginId getSourceId() const;

    const SourceRuntimeConfiguration& getRuntimeConfiguration() const { return configuration; }

private:
    SourceRuntimeConfiguration configuration;
    /// Used to print the data source via the overloaded '<<' operator.
    std::unique_ptr<SourceThread> sourceThread;
};

}

FMT_OSTREAM(NES::SourceHandle);
