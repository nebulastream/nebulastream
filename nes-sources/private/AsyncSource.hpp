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

#include <memory>
#include <ostream>
#include <stop_token>
#include <string_view>
#include <Configurations/ConfigField.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>

namespace NES
{

/// Consumer half of an asynchronously executed operator: takes the buffers handed off by the paired
/// `Handoff` sink, evaluates the async call graph per row, and materializes rows in the target output
/// schema into newly allocated output TupleBuffers supplied by `SourceThread`.
///
/// The calls run on one event loop shared by all Async sources; the source thread only waits for them.
/// They run across buffer boundaries: up to `MAX_CONCURRENCY` rows are in flight at once, whichever handed-off
/// buffers they belong to, and the buffers are emitted in the order they were handed off.
///
/// Handed-off input buffers are strictly read-only and are released as soon as their rows finish evaluation.
/// If a handed-off buffer produces more rows than fit into one output TupleBuffer (when the target output
/// schema is wider than the input schema), its rows are split across sequential chunks for the same
/// (OriginId, SequenceNumber).
class AsyncSource final : public Source
{
public:
    static constexpr std::string_view NAME = "Async";

    AsyncSource(const AsyncSourceConfig& config, const SourceDescriptor& sourceDescriptor);
    AsyncSource(const AsyncSource&) = delete;
    AsyncSource& operator=(const AsyncSource&) = delete;
    AsyncSource(AsyncSource&&) = delete;
    AsyncSource& operator=(AsyncSource&&) = delete;
    ~AsyncSource() override;

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override;
    void open(std::shared_ptr<AbstractBufferProvider> bufferProvider) override;
    void close() override;

    /// Origin id, sequence and chunk number, and watermark are derived from the handed-off buffers.
    [[nodiscard]] bool addsMetadata() const override { return true; }

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
