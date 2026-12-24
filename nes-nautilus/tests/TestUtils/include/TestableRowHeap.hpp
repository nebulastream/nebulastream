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

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Interface/Record.hpp>
#include <Interface/RowHeap/RowHeap.hpp>
#include <Interface/RowHeap/RowHeapRef.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <nautilus/Engine.hpp>
#include <CompilationContext.hpp>
#include <DataStructureTestUtils.hpp>
#include <Module.hpp>

namespace NES::TestUtils
{

/// Exercises RowHeapRef, RowHeapTupleLayout, and RowHeapComparator through compiled/interpreted Nautilus functions
/// registered in a single CompilationContext module, mirroring how physical operators use RowHeapRef.
class TestableRowHeap
{
public:
    TestableRowHeap(
        const std::vector<DataType>& fieldTypes,
        AbstractBufferProvider& bufferManager,
        EngineMode mode,
        uint64_t capacity,
        uint64_t varSizedPageSize,
        RowHeapComparator::RecordComparator recordComparator);

    ~TestableRowHeap() = default;
    TestableRowHeap(const TestableRowHeap&) = delete;
    TestableRowHeap& operator=(const TestableRowHeap&) = delete;
    TestableRowHeap(TestableRowHeap&&) = delete;
    TestableRowHeap& operator=(TestableRowHeap&&) = delete;

    void insert(const AnyVec& record);
    [[nodiscard]] uint64_t size();
    [[nodiscard]] AnyVec readAt(uint64_t index);
    void sortRows();
    [[nodiscard]] std::vector<AnyVec> toVector();

    [[nodiscard]] const TupleBuffer& buffer() const { return heapBuffer; }

    [[nodiscard]] RowHeap raw() const { return RowHeap::load(heapBuffer); }

private:
    std::vector<DataType> dataTypes;
    TupleBuffer heapBuffer;
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members)
    AbstractBufferProvider& bufferManager;
    std::vector<Record::RecordFieldIdentifier> projections;
    nautilus::engine::NautilusEngine engine;
    std::optional<nautilus::engine::CompiledModule> compiledModule;
    std::unique_ptr<RowHeapComparator> comparator;
    std::optional<PipelineFunction<void(TupleBuffer*, AbstractBufferProvider*, AnyVec*)>> insertFn;
    std::optional<PipelineFunction<uint64_t(TupleBuffer*)>> sizeFn;
    std::optional<PipelineFunction<void(TupleBuffer*, uint64_t, AnyVec*)>> readAtFn;
    std::optional<PipelineFunction<void(TupleBuffer*)>> sortRowsFn;
    std::optional<PipelineFunction<void(TupleBuffer*, std::vector<AnyVec>*)>> readAllFn;
};

}
