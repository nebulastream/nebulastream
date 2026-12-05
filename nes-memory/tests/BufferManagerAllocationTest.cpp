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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <tuple>
#include <unistd.h>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// total_memory_in_bytes is user configuration. An unsatisfiable budget must throw in every build type,
/// also in Release where INVARIANT is compiled out (the nightly crashed with a SIGSEGV in that case).

TEST(BufferManagerAllocationTest, PoolLargerThanPhysicalMemoryThrows)
{
    const auto physicalMemoryInBytes = static_cast<size_t>(sysconf(_SC_PHYS_PAGES)) * static_cast<size_t>(sysconf(_SC_PAGE_SIZE));
    constexpr uint32_t bufferSize = 1024 * 1024;
    ASSERT_EXCEPTION_ERRORCODE(
        BufferManager::create(
            2 * physicalMemoryInBytes, 0.0, BufferAlignment{64}, bufferSize, std::make_shared<NesDefaultMemoryAllocator>()),
        ErrorCode::CannotAllocateBuffer);
}

TEST(BufferManagerAllocationTest, FailedAllocationThrows)
{
    NesDefaultMemoryAllocator allocator;
    ASSERT_EXCEPTION_ERRORCODE(
        std::ignore = allocator.allocate(std::numeric_limits<size_t>::max() / 2, 64), ErrorCode::CannotAllocateBuffer);
}

}
