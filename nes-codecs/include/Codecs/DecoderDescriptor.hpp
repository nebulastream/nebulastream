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

#include <cstddef>
#include <expected>
#include <ostream>
#include <utility>

#include <Identifiers/Identifier.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/ReflectionFwd.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// The decoder that a query applies to a source, such as `ZSTD` in `SELECT * FROM ZSTD(stream)`.
/// No codec has options yet, so the codec's type is all a descriptor holds.
/// A descriptor exists only for a registered codec, so a worker can create the decoder without checking again.
class DecoderDescriptor final
{
public:
    /// Fails with UnknownPluginType if no codec of the type is registered.
    [[nodiscard]] static std::expected<DecoderDescriptor, Exception> create(Identifier type);

    [[nodiscard]] const Identifier& getType() const { return type; }

    friend bool operator==(const DecoderDescriptor& lhs, const DecoderDescriptor& rhs) = default;
    friend std::ostream& operator<<(std::ostream& out, const DecoderDescriptor& descriptor);

private:
    friend struct Unreflector<DecoderDescriptor>;

    explicit DecoderDescriptor(Identifier type) : type(std::move(type)) { }

    Identifier type;
};

template <>
struct Reflector<DecoderDescriptor>
{
    Reflected operator()(const DecoderDescriptor& descriptor, const ReflectionContext& context) const;
};

template <>
struct Unreflector<DecoderDescriptor>
{
    DecoderDescriptor operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

}

namespace NES::detail
{
struct ReflectedDecoderDescriptor
{
    Identifier type;
};
}

template <>
struct std::hash<NES::DecoderDescriptor>
{
    size_t operator()(const NES::DecoderDescriptor& descriptor) const noexcept;
};

FMT_OSTREAM(NES::DecoderDescriptor);
