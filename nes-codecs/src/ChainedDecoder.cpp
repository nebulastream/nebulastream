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


#include <Codecs/ChainedDecoder.hpp>

#include <memory>
#include <utility>

#include <Codecs/Decoder.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// The first decoder's context: its buffers come from the source, and its output goes to the second decoder.
class IntoSecondDecoder final : public DecoderContext
{
public:
    IntoSecondDecoder(Decoder& second, DecoderContext& sourceContext) : second(second), sourceContext(sourceContext) { }

    TupleBuffer allocateBuffer() override { return sourceContext.allocateBuffer(); }

    void emit(TupleBuffer decoded) override { second.decode(decoded, sourceContext); }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferProvider() const override { return sourceContext.getBufferProvider(); }

private:
    /// NOLINTBEGIN(cppcoreguidelines-avoid-const-or-ref-data-members) the context exists only during one call of the chained decoder
    Decoder& second;
    DecoderContext& sourceContext;
    /// NOLINTEND(cppcoreguidelines-avoid-const-or-ref-data-members)
};
}

ChainedDecoder::ChainedDecoder(std::unique_ptr<Decoder> first, std::unique_ptr<Decoder> second)
    : first(std::move(first)), second(std::move(second))
{
    PRECONDITION(this->first and this->second, "A chain needs two decoders");
}

void ChainedDecoder::decode(const TupleBuffer& encoded, DecoderContext& context)
{
    IntoSecondDecoder intoSecond{*second, context};
    first->decode(encoded, intoSecond);
}

void ChainedDecoder::flush(DecoderContext& context)
{
    IntoSecondDecoder intoSecond{*second, context};
    first->flush(intoSecond);
    second->flush(context);
}

}
