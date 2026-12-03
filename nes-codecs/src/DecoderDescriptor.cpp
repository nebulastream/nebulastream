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


#include <Codecs/DecoderDescriptor.hpp>

#include <cstddef>
#include <expected>
#include <functional>
#include <ostream>
#include <utility>

#include <Identifiers/Identifier.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <DecoderRegistry.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

std::expected<DecoderDescriptor, Exception> DecoderDescriptor::create(Identifier type)
{
    if (not DecoderRegistry::instance().contains(type.asCanonicalString()))
    {
        return std::unexpected{UnknownPluginType(
            "The decoder type '{}' is not registered. If it is a plugin, make sure you activated it. Registered decoders: {}",
            type,
            fmt::join(DecoderRegistry::instance().getRegisteredNames(), ", "))};
    }
    return DecoderDescriptor{std::move(type)};
}

std::ostream& operator<<(std::ostream& out, const DecoderDescriptor& descriptor)
{
    return out << fmt::format("Decoder({})", descriptor.getType());
}

Reflected Reflector<DecoderDescriptor>::operator()(const DecoderDescriptor& descriptor, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedDecoderDescriptor{.type = descriptor.getType()});
}

DecoderDescriptor Unreflector<DecoderDescriptor>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [type] = context.unreflect<detail::ReflectedDecoderDescriptor>(reflected);
    if (not DecoderRegistry::instance().contains(type.asCanonicalString()))
    {
        throw CannotDeserialize("The decoder type '{}' is not registered", type);
    }
    return DecoderDescriptor{std::move(type)};
}

}

size_t std::hash<NES::DecoderDescriptor>::operator()(const NES::DecoderDescriptor& descriptor) const noexcept
{
    return std::hash<NES::Identifier>{}(descriptor.getType());
}
