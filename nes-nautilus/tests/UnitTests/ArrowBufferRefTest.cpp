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
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/BufferRef/ArrowBufferRef.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/Allocator/SharedMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <gtest/gtest.h>

namespace NES
{
namespace
{
constexpr uint32_t BUFFER_SIZE = 4096;

class ArrowBufferRefTest : public testing::Test
{
protected:
    std::shared_ptr<BufferManager> manager
        = BufferManager::create(1U << 26U, 0.9, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    std::shared_ptr<ArrowBufferRef> layout = std::dynamic_pointer_cast<ArrowBufferRef>(LowerSchemaProvider::lowerSchemaToArrow(
        BUFFER_SIZE, Schema<QualifiedUnboundField, Ordered>{QualifiedUnboundField{Identifier::parse("V"), DataType::Type::VARSIZED}}));

    /// A buffer with a value of `size` bytes in a child buffer, as the input of a pipeline.
    TupleBuffer makeInput(const size_t size) const
    {
        auto input = manager->getBufferBlocking();
        auto child = *manager->getUnpooledBuffer(size);
        std::ranges::fill(child.getAvailableMemoryArea(), std::byte{5});
        [[maybe_unused]] const auto index = input.storeChildBuffer(child);
        return input;
    }

    static std::span<const std::byte> valueOf(const TupleBuffer& input)
    {
        return input.withChildBuffer(
            ChildBufferIndex{0}, [](const TupleBufferView view) { return std::span<const std::byte>{view.getAvailableMemoryArea()}; });
    }

    /// Writes the pointer and the size of a value as writeRecord does.
    void write(TupleBuffer& buffer, const uint64_t record, const std::byte* data, const uint64_t size) const
    {
        const struct
        {
            const std::byte* data;
            uint64_t size;
        } pending{data, size};
        std::memcpy(
            buffer.getAvailableMemoryArea().subspan(layout->getFields()[0].dataOffset + (record * sizeof(pending))).data(),
            &pending,
            sizeof(pending));
    }

    const std::byte* values(const TupleBuffer& buffer) const
    {
        return ArrowBufferRef::resolve(buffer, layout->getLocation(buffer, 0, ArrowBufferRef::Region::VALUES));
    }
};

TEST_F(ArrowBufferRefTest, TakesOverTheBufferOfALargeValue)
{
    constexpr uint64_t size = 1'000'000;
    auto output = manager->getBufferBlocking();
    const std::byte* value = nullptr;
    {
        const auto input = makeInput(size);
        value = valueOf(input).data();
        /// A value inside of the child buffer, 10 bytes after its start.
        write(output, 0, value + 10, size - 10);
        layout->finalizeBuffer(output, *manager, 1, &input);
    }
    /// The output keeps the value alive, although the input is gone.
    EXPECT_EQ(values(output), value + 10);
    EXPECT_EQ(values(output)[size - 11], std::byte{5});
    EXPECT_EQ(manager->getNumOfUnpooledBuffers(), 1);
}

TEST_F(ArrowBufferRefTest, CopiesSmallValuesAndSeveralValues)
{
    const auto small = makeInput(1000);
    auto first = manager->getBufferBlocking();
    write(first, 0, valueOf(small).data(), 1000);
    layout->finalizeBuffer(first, *manager, 1, &small);
    EXPECT_NE(values(first), valueOf(small).data());

    const auto large = makeInput(1'000'000);
    auto second = manager->getBufferBlocking();
    write(second, 0, valueOf(large).data(), 500'000);
    write(second, 1, valueOf(large).data() + 500'000, 500'000);
    layout->finalizeBuffer(second, *manager, 2, &large);
    EXPECT_NE(values(second), valueOf(large).data());
    EXPECT_EQ(values(second)[999'999], std::byte{5});
}

/// The processes of UDFs see only shared memory. A large value elsewhere, such as in memory for a GPU, is copied into it.
TEST_F(ArrowBufferRefTest, CopiesALargeValueIntoSharedMemory)
{
    const auto shared
        = BufferManager::create(1U << 24U, 0.9, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<SharedMemoryAllocator>(1U << 25U));
    const auto input = makeInput(1'000'000);
    auto output = shared->getBufferBlocking();
    write(output, 0, valueOf(input).data(), 1'000'000);
    layout->finalizeBuffer(output, *shared, 1, &input);
    EXPECT_NE(values(output), valueOf(input).data());
    const auto mapping = SharedMemoryAllocator::containing(output.getAvailableMemoryArea().data());
    ASSERT_TRUE(mapping.has_value());
    EXPECT_TRUE(mapping->contains(values(output), 1'000'000));
}
}
}
