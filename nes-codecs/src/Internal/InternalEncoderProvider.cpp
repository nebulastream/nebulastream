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

#include <InternalEncoderProvider.hpp>

#include <memory>
#include <string>

#include <DataTypes/DataType.hpp>
#include <ErrorHandling.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{
std::shared_ptr<InternalEncoder> createInternalEncoder(const DataType fieldType, const std::string& encoderIdentifier)
{
    if (const auto encoderFactory = InternalEncoderRegistry::instance().find(encoderIdentifier))
    {
        return (*encoderFactory)(InternalEncoderRegistryArguments{.fieldType = fieldType});
    }
    throw UnknownInternalCodec("Unknown InternalEncoder type: {}", encoderIdentifier);
}
}
