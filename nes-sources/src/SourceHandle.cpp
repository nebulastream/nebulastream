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

#include <Sources/SourceHandle.hpp>

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <ostream>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceReturnType.hpp>
#include <fmt/format.h>
#include <BackpressureManager.hpp>
#include <SourceThread.hpp>

namespace NES
{
std::ostream& operator<<(std::ostream& os, const SourceInstanceId& sourceInstanceId)
{
    return os << fmt::format("{:#x}", sourceInstanceId.sourceInstanceAddress);
}

/// Not `= default`: an out-of-line defaulted friend comparison crashes clang 19 (fixed in newer clang)
bool operator==(const SourceInstanceId& lhs, const SourceInstanceId& rhs)
{
    return lhs.sourceInstanceAddress == rhs.sourceInstanceAddress;
}

SourceHandle::SourceHandle(
    BackpressureListener backpressureListener,
    const std::vector<OriginId>& originIds,
    SourceRuntimeConfiguration configuration,
    std::shared_ptr<AbstractBufferProvider> bufferPool,
    std::unique_ptr<Source> sourceImplementation)
    : configuration(configuration)
{
    this->sourceThread = std::make_unique<SourceThread>(
        std::move(backpressureListener), originIds, std::move(bufferPool), std::move(sourceImplementation));
}

SourceHandle::~SourceHandle() = default;

bool SourceHandle::start(SourceReturnType::EmitFunction&& emitFunction) const
{
    return this->sourceThread->start(std::move(emitFunction));
}

void SourceHandle::stop() const
{
    this->sourceThread->stop();
}

SourceReturnType::TryStopResult SourceHandle::tryStop(const std::chrono::milliseconds timeout) const
{
    return this->sourceThread->tryStop(timeout);
}

const std::vector<OriginId>& SourceHandle::getOriginIds() const
{
    return this->sourceThread->getOriginIds();
}

std::ostream& operator<<(std::ostream& out, const SourceHandle& sourceHandle)
{
    return out << *sourceHandle.sourceThread;
}

}

std::size_t std::hash<NES::SourceInstanceId>::operator()(const NES::SourceInstanceId& obj) const noexcept
{
    return obj.sourceInstanceAddress;
}
