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

#include <TestableRowHeap.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <ranges>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Interface/RowHeap/RowHeap.hpp>
#include <Interface/RowHeap/RowHeapRef.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <CompilationContext.hpp>
#include <DataStructureTestUtils.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES::TestUtils
{

/// NOLINTBEGIN(bugprone-unchecked-optional-access, performance-unnecessary-value-param)
TestableRowHeap::TestableRowHeap(
    const std::vector<DataType>& fieldTypes,
    AbstractBufferProvider& bufferManager,
    const EngineMode mode,
    const uint64_t capacity,
    const uint64_t varSizedPageSize,
    RowHeapComparator::RecordComparator recordComparator)
    : dataTypes(fieldTypes), bufferManager(bufferManager), engine(makeEngine(mode))
{
    const auto schema = createSchemaFromDataTypes(dataTypes);
    projections
        = schema | std::views::transform([](const auto& field) { return field.getFullyQualifiedName(); }) | std::ranges::to<std::vector>();
    auto layout = std::make_shared<RowHeapTupleLayout>(schema);

    heapBuffer = bufferManager.getUnpooledBuffer(RowHeap::getMainBufferSize(capacity, layout->getSizeInBytes())).value();
    RowHeap::init(
        heapBuffer, bufferManager, capacity, layout->getSizeInBytes(), varSizedPageSize, RowHeapRef::getVarSizedFieldOffsets(schema));

    auto module = engine.createModule();
    CompilationContext compilationCtx{module};
    comparator = std::make_unique<RowHeapComparator>(compilationCtx, layout, recordComparator);
    const auto* const comparatorPtr = comparator.get();

    insertFn.emplace(compilationCtx.registerFunction(
        std::function(
            [layout,
             dataTypes = dataTypes,
             projections = projections,
             capacity,
             comparatorPtr,
             recordComparator = std::move(recordComparator)](
                nautilus::val<TupleBuffer*> buffer, nautilus::val<AbstractBufferProvider*> bm, nautilus::val<AnyVec*> rec)
            {
                const Record record = buildRecordFromAnyVec(rec, projections, dataTypes);
                const RowHeapRef rows{BorrowedNautilusBuffer::from(buffer), layout};
                if (rows.size() < nautilus::val<uint64_t>{capacity})
                {
                    rows.push(record, bm, *comparatorPtr);
                }
                else if (recordComparator(record, rows.at(nautilus::val<uint64_t>{0})))
                {
                    rows.replaceTop(record, bm, *comparatorPtr);
                }
            }),
        "rowHeapInsert"));

    sizeFn.emplace(compilationCtx.registerFunction(
        std::function(
            [layout](nautilus::val<TupleBuffer*> buffer) -> nautilus::val<uint64_t>
            {
                const RowHeapRef rows{BorrowedNautilusBuffer::from(buffer), layout};
                return rows.size();
            }),
        "rowHeapSize"));

    readAtFn.emplace(compilationCtx.registerFunction(
        std::function(
            [layout, dataTypes = dataTypes, projections = projections](
                nautilus::val<TupleBuffer*> buffer, nautilus::val<uint64_t> index, nautilus::val<AnyVec*> out)
            {
                const RowHeapRef rows{BorrowedNautilusBuffer::from(buffer), layout};
                const auto record = rows.at(index);
                storeRecordToAnyVec(out, record, projections, dataTypes);
            }),
        "rowHeapReadAt"));

    sortRowsFn.emplace(compilationCtx.registerFunction(
        std::function(
            [layout, comparatorPtr](nautilus::val<TupleBuffer*> buffer)
            {
                const RowHeapRef rows{BorrowedNautilusBuffer::from(buffer), layout};
                rows.sortRows(*comparatorPtr);
            }),
        "rowHeapSortRows"));

    readAllFn.emplace(compilationCtx.registerFunction(
        std::function(
            [layout, dataTypes = dataTypes, projections = projections](
                nautilus::val<TupleBuffer*> buffer, nautilus::val<std::vector<AnyVec>*> outVector)
            {
                const RowHeapRef rows{BorrowedNautilusBuffer::from(buffer), layout};
                const auto numberOfRows = rows.size();
                for (nautilus::val<uint64_t> index = 0; index < numberOfRows; ++index)
                {
                    const auto record = rows.at(index);
                    auto out = anyVecPushBack(outVector, nautilus::val<size_t>{dataTypes.size()});
                    storeRecordToAnyVec(out, record, projections, dataTypes);
                }
            }),
        "rowHeapReadAll"));

    compiledModule = module.compile();
    compilationCtx.resolveAfterCompilation(*compiledModule);
}

/// NOLINTEND(bugprone-unchecked-optional-access, performance-unnecessary-value-param)

void TestableRowHeap::insert(const AnyVec& record)
{
    /// const_cast: insertFn's signature requires AnyVec* even though the trace lambda only reads from it.
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast, bugprone-unchecked-optional-access)
    (*insertFn)(&heapBuffer, &bufferManager, const_cast<AnyVec*>(&record));
}

uint64_t TestableRowHeap::size()
{
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    return (*sizeFn)(&heapBuffer);
}

AnyVec TestableRowHeap::readAt(const uint64_t index)
{
    AnyVec out(dataTypes.size());
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    (*readAtFn)(&heapBuffer, index, &out);
    return out;
}

void TestableRowHeap::sortRows()
{
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    (*sortRowsFn)(&heapBuffer);
}

std::vector<AnyVec> TestableRowHeap::toVector()
{
    std::vector<AnyVec> out;
    out.reserve(RowHeap::load(heapBuffer).size());
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    (*readAllFn)(&heapBuffer, &out);
    return out;
}

}
