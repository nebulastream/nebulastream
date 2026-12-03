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

#include <Codecs/Decoder.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ExecutablePipelineStage.hpp>

namespace NES
{

/// Runs a compiled pipeline in the source thread, as the last decoder of the source.
/// The pipeline is a sequential input formatter, which turns the bytes of the source into tuples in stream order.
/// Its first buffer starts the pipeline, which compiles it, and the end of the stream stops it.
class PipelineStageDecoder final : public Decoder
{
public:
    PipelineStageDecoder(PipelineId pipelineId, std::unique_ptr<ExecutablePipelineStage> stage);

    void decode(const TupleBuffer& encoded, DecoderContext& context) override;
    void flush(DecoderContext& context) override;

private:
    PipelineId pipelineId;
    std::unique_ptr<ExecutablePipelineStage> stage;
    bool started = false;
    /// The pipeline's emit operator tracks the chunks of every input sequence number, so each input buffer needs one of its own.
    /// The source thread numbers the output buffers again.
    SequenceNumber::Underlying nextSequenceNumber = SequenceNumber::INITIAL;
};

}
