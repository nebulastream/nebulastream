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

#include <functional>
#include <memory>
#include <string>

#include <DataTypes/DataType.hpp>
#include <Util/RuntimeRegistry.hpp>
#include <InternalDecoder.hpp>

namespace NES
{

using InternalDecoderRegistryReturnType = std::shared_ptr<InternalDecoder>;

struct InternalDecoderRegistryArguments
{
    /// DataType of the field that the Decoder is applied to.
    DataType fieldType;
};

using InternalDecoderFactoryFn = std::function<InternalDecoderRegistryReturnType(InternalDecoderRegistryArguments)>;

/// Keyed by the same name as the InternalEncoderRegistry, so that an encoder and its decoder are found via the same identifier.
class InternalDecoderRegistry : public RuntimeRegistry<InternalDecoderRegistry, std::string, InternalDecoderFactoryFn, false>
{
public:
    static InternalDecoderRegistry& instance();
};

}
