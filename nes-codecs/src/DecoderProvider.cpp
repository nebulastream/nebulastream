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

#include <Codecs/DecoderProvider.hpp>

#include <memory>

#include <Codecs/Decoder.hpp>
#include <Codecs/DecoderDescriptor.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <DecoderRegistry.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

std::unique_ptr<Decoder> provideDecoder(const DecoderDescriptor& descriptor)
{
    if (const auto factory = DecoderRegistry::instance().find(descriptor.getType().asCanonicalString()))
    {
        return (*factory)();
    }
    throw UnknownPluginType(
        "Unknown decoder {}, registered decoders: {}",
        descriptor.getType(),
        fmt::join(DecoderRegistry::instance().getRegisteredNames(), ", "));
}

}
