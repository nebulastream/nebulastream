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
#include <string>
#include <vector>
#include <Model.hpp>

namespace NES
{
struct RuntimeMetadata
{
    std::vector<size_t> inputShape;
    size_t nDim = 0;
    std::string functionName;
    size_t inputSize = 0;
    size_t outputSize = 0;
};

/// One worker thread's handle on a model. A backend creates one per worker thread for a model at once
/// (see `OpenVinoRuntimeBackend::createPerWorker`), so the handles can share what a model needs only once.
class RuntimeBackend
{
public:
    virtual ~RuntimeBackend() = default;

    [[nodiscard]] virtual const RuntimeMetadata& getMetadata() const = 0;
    virtual void infer(std::byte* inputBuffer, size_t inputBufferSize, std::byte* outputBuffer, size_t outputBufferSize) = 0;
};
}
